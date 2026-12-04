# Ad Click Aggregator Design Doc

An Ad Click Aggregator collects and aggregates ad clicks so advertisers can track their ads' performance and tune campaigns. Ads are shown on a website or app, like Facebook.

## 1. Functional Requirements
- **FR1** A user clicks an ad and is redirected to the advertiser's website.
- **FR2** Advertisers query click metrics for their ads over a time range, at 1-minute, 1-hour or 1-day granularity.
- **Rule** One click is counted per impression. Repeat clicks on the same ad impression count once.
- **Out of scope:** ad targeting, ad serving, cross-device tracking, offline channels, and advanced click-fraud detection.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Redirect: AP.** It depends only on the token, so it works with Postgres, Flink and ClickHouse down. **Ingestion: AP.** Clicks are accepted even when Flink or ClickHouse is down, then counted later. **Metrics: eventually consistent.** Recent minutes are *provisional*; counts become *final* after reconciliation. The API's `final` flag says which, and billing reads only final buckets. |
| **Performance** | Redirect p99 < 50 ms (server side). **Freshness:** a click shows in metrics within 2 min (p99). Query p95 < 1 s. **Final counts:** by 02:00 UTC the next day. |

**Picked**
| Requirement | Target |
|---|---|
| **Fault tolerance** | Every click Kafka acknowledged is counted **exactly once**, despite crashes and retries. |
| **Correctness** | Final counts match a recount from the raw log exactly. Provisional counts are within 0.1%. |
| **Availability** | Redirect 99.99%; metrics query 99.9% |

**Not prioritized:**
- **Durability:** covered under fault tolerance; Kafka keeps 3 replicas, and the raw log in S3 is the source of truth.
- **Audit:** the raw clicks in S3 settle billing disputes.
- **Security:** advertisers see only their own ads. Click tokens are HMAC-signed (a keyed hash), so they can't be forged or pointed at another site. Fraud ML is out of scope.
- **Fairness:** per-advertiser rate limits on queries.
- **Low cost:** aggregates are small, and the raw log is ~15 GB/day compressed in S3.

## 3. Constraints
- **Traffic:**
  - Clicks (writes): 10k/s peak, ~2k/s average (~200M/day).
  - Queries (reads): ~1k QPS from advertiser dashboards.
- **Data:**
  - 10M active ads.
  - Raw click event: ~300 B (IDs, timestamp, IP, user agent).
  - Retention: minute-level metrics for 90 days; hourly and daily metrics and raw clicks for years.
- **Growth:** 10× peak traffic (100k clicks/s), and years of raw clicks and rollups, without a redesign.

## 4. API
- **FR1** `GET /click-redirect?token=<HMAC-signed {impression_id, ad_id, target_url, issued_at}> -> 302 Location: target_url`
  - Expired token: redirected, not counted. Bad signature: 400, since its URL can't be trusted.
- **FR2** `GET /ads/{ad_id}/metrics?from&to&granularity=1m|1h|1d&timezone=America/New_York&cursor -> {buckets:[{bucket_start, clicks, final // reconciled}], next_cursor // next bucket_start, stale // served from cache because ClickHouse timed out}`
  - Pages of up to 10k buckets. Cursor, not page number: each page is a sort-key range scan from the cursor, while a page number would make ClickHouse skip all earlier rows.
  - Own ads only; `timezone` defaults to the account's. 400 if the range is too long for the granularity.

## 5. Database Schema
| Store / table | Fields |
|---|---|
| Postgres `ads` | ad_id (PK), advertiser_id (index), campaign_id, target_url, status |
| Kafka `clicks` | impression_id (partition key; why: Scalability), ad_id, received_at (server time, UTC), ip, user_agent |
| S3 `raw_clicks` | Kafka fields plus kafka_partition, kafka_offset, as Parquet (a columnar file format). One folder per date and hour (`date=2026-12-04/hour=13/`) |
| ClickHouse `ad_clicks_1m` | ad_id + minute_ts (sort key; minute_ts is the start of the UTC minute), clicks, version. Partitioned by day, so reconciliation can replace a whole day; TTL 90 days |
| ClickHouse `ad_clicks_1h`, `ad_clicks_1d` | ad_id + hour_ts / day_ts (sort key), clicks, version. Rebuilt after reconciliation (aggregation step 4); kept for years |
| ClickHouse `reconciled_days` | day (sort key). Days are reconciled in order, so max(day) is the watermark |

**version:** ClickHouse tables are ReplacingMergeTree (of the rows with the same key, the one with the highest version wins). Flink writes its emit time, so a late update replaces the earlier count.

## 6. High-Level Architecture
```mermaid
flowchart LR
  U[User] --> CS[Click Service]
  CS -->|302| ADV[Advertiser site]
  CS --> K[(Kafka clicks)]
  K --> F[Flink<br/>dedup + 1-min windows]
  F --> CH[(ClickHouse<br/>1m / 1h / 1d)]
  K --> KC[Kafka Connect S3 sink<br/>batched Parquet files]
  KC --> S3[(S3 raw log)]
  S3 --> B[Reconciliation SQL<br/>ClickHouse reads S3<br/>daily]
  B --> CH
  A[Advertiser] --> QS[Query Service]
  QS --> RC[(Redis cache)]
  QS --> CH
  QS --> PG[(Postgres ads)]
```

## 7. How Each Functional Requirement Works
**FR1 Click and redirect** (`GET /click-redirect?token=…`)
1. The Click Service verifies the HMAC and expiry (24 h). `target_url` is in the token, so there is no lookup and no cache to miss.
2. It produces the click to Kafka with `acks=all` and an idempotent producer (all in-sync replicas have it; retries don't duplicate). It waits for the ack up to Kafka's p99.9 (~20 ms); past that it redirects anyway while the producer retries in the background for up to 5 min.
3. It returns `302` to `target_url`, whether or not the click was counted.

**FR2 Query metrics** (`GET /ads/{id}/metrics`)
1. The Query Service checks that the ad belongs to the caller (ownership cached in memory for 5 min).
2. If Redis has the same query's result from the last 30 s, it returns that. Otherwise it queries ClickHouse and caches the result for 1 h.
3. `granularity` picks the table: `_1m` (up to 90 days, else 400); `_1h` or `_1d` for rolled-up periods, plus sums of `_1m` for the recent ones not yet rolled up. Day buckets for a non-UTC timezone are summed from hours (from minutes for 30/45-minute offsets), never from UTC days.
4. It runs `SELECT minute_ts, clicks FROM ad_clicks_1m FINAL WHERE ad_id = ? AND minute_ts BETWEEN …`, one sort-key range scan. `FINAL` keeps the highest version of each row, since a replaced row lingers until a background merge; on one ad's rows it is cheap.
5. Buckets in days up to the watermark (max(day) in `reconciled_days`) are marked `final`.

**Aggregation pipeline** (keeps FR2 fresh)
1. Flink keys by impression_id and keeps the first click per impression (24 h state). One impression's clicks share a Kafka partition and arrive in offset order, so this is the lowest-offset click.
2. It counts in 1-minute event-time windows (by when the click happened, not when it was processed), in two stages so a hot ad isn't one hot key: by (ad_id, hash(impression_id) mod 16), then summed by ad_id. The watermark (the point after which a window counts as complete) trails by 30 s; events up to 5 min late still update their window, and later ones are left to reconciliation.
3. Each window emits its **full total** for (ad_id, minute), upserted into ClickHouse in batches: one INSERT every 5 s or 50k rows. The sink skips rows for days already in `reconciled_days`, so a Kafka replay can't overwrite final counts.
4. Reconciliation is SQL in ClickHouse that reads the S3 files (`s3()` table function); as a separate implementation from Flink, it turns a stream bug into a mismatch. It recounts day D at 00:30 UTC on D+1: clicks received on D reach Kafka by 00:05 (the producer's 5-min retry limit) and land in S3 within one more 5-min file, and Flink's watermark is past D's end plus the 5-min lateness, so the stream writes nothing more for D. It keeps the lowest-offset click per impression (Flink's rule), skipping impressions already seen in the last 24 h of D−1 (the token's lifetime), and writes the counts to a staging table. If the day's total differs from the stream's by more than 0.1%, it alerts. It then replaces day D's partition of `_1m` with the staging table in one step, rebuilds D's rows in `_1h` and `_1d` with `INSERT … SELECT sum(clicks) … FROM ad_clicks_1m`, and records D in `reconciled_days`. Rollups are not materialized views, because a view would add every upsert again.

**Raw-log pipeline** (feeds reconciliation)
1. Up to 64 sink tasks (one per Kafka partition) buffer clicks per hour folder, chosen by `received_at`.
2. A file closes every 5 min or at 400k records and is uploaded as Parquet; only then are the offsets committed.
3. After a crash the sink re-reads from the last committed offset, so a click can land in S3 twice. That's harmless: reconciliation's per-impression dedup drops the copy.
4. An hourly job compacts each hour folder into ~128 MB files.

## 8. Deep Dive

### Component tech choices
- **Click buffer: Kafka, not writing straight to ClickHouse.** A durable 7-day log lets Flink, the S3 sink and replays each read every click on their own, and redirects keep working when they are down.
- **Stream processing: Flink, not dedup in ClickHouse.** ClickHouse removes duplicates only when it merges parts, so exact counts would need `FINAL` or `uniqExact` over raw clicks on every query; Flink drops duplicates before counting.
- **Aggregates: ClickHouse, not Cassandra or Druid/Pinot.** Cassandra has no group-by, so rollups and timezone sums would move into application code. Druid and Pinot fit the queries too, but ClickHouse can also read S3 and rewrite rows in SQL, so reconciliation needs no other system.
- **Raw log: S3, not a ClickHouse table or Cassandra.** Years of raw clicks (~55 TB/year at 10×) cost far less in S3 than on replicated SSDs, the source of truth must not share ClickHouse's failures, and reconciliation scans whole days, which Cassandra (built for key lookups) does poorly. A short-TTL raw ClickHouse table is worth adding only for ad-hoc slicing.
- **S3 writer: Kafka Connect, not Flink's FileSink.** The raw log must not depend on the job it checks.
- **Reconciliation: ClickHouse reading S3, not Spark.** A run reads well under 1 TB, so Spark would be one more system for no gain.
- **Query cache: Redis, not no cache or ClickHouse's query cache.** Without one, every dashboard refresh hits ClickHouse (10k QPS at 10×), and a 30-s cache stays well inside the 2-min freshness target. ClickHouse's cache is per server and gone when ClickHouse is down, exactly when the stale fallback needs it.
- **Ad metadata: Postgres, not a NoSQL store.** It is small and relational (ads belong to advertisers), with no scale that needs NoSQL.

### Fault tolerance (exactly-once counting)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Duplicate click** (producer retry, double click, user retry after a crash): counted twice. | Idempotent producer, plus Flink dedup by impression_id. | Kafka transactions alone: they stop producer duplicates but not a user's double click. |
| **Click Service crashes while a slow produce is still retrying:** a few clicks lost. | Accepted: it needs a crash inside a rare sub-second window. | Spool each click to local disk first: an fsync on every redirect for a loss this rare. |
| **Kafka unreachable past the 5-min retry:** click dropped, unbilled. | Log it with its impression_id for manual backfill. Page when `click_events_dropped_total` > 0 for 1 min; warn earlier on producer errors. | Retry forever: unbounded memory on every Click Service host during an outage. |
| **Flink crash:** events since the last checkpoint replay. | Offsets and state restore together; re-emitted windows overwrite the same row. | A two-phase-commit sink to ClickHouse: it would hold results until each checkpoint (see Performance), and idempotent upserts already make replays safe. |
| **ClickHouse write fails:** window result missing. | Retry with backoff and jitter; after 5 failures, restart from the checkpoint. Warn when Flink lag > 2 min for 5 min; page when > 10 min. | Skip the window and let reconciliation fix it: provisional counts would be wrong until the next day. |
| **Kafka replay after buckets are final:** stream rows overwrite final counts. | Flink's sink skips days already reconciled (aggregation step 3). | Block replays: replays are how stream bugs get fixed, so they must be safe, not blocked. |
| **S3 sink crash:** buffered clicks not in S3. | Re-reads from the last committed offset; duplicates in S3 are dropped by reconciliation's dedup. Alert when sink lag > 15 min, since reconciliation waits on it. | Exactly-once files (named by offset, never cut by wall-clock time): extra rules to prevent duplicates the recount already removes. |
| **Malformed event:** job crash loop. | DLQ (dead-letter queue) topic and alert. | Drop it silently: hides producer bugs and loses the evidence. |
| **Event over 5 min late:** missing from provisional counts. | Counted by reconciliation. | Allow more lateness: more window state held open for very few events. |

The backstop for every row is the recount from S3: if the stream has any bug, counts still converge to the raw log.

### Correctness (counting rules with no failures)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Invented or repeated impressions** inflate counts. | impression_ids come from signed tokens, and Flink dedups for 24 h, the token's lifetime. | Dedup by IP and ad: many users share one IP behind NAT, and one user's IP changes. |
| **Flink and reconciliation pick different clicks** of one impression, so they disagree without a bug. | Both keep the lowest-offset click (aggregation step 1). | Keep the earliest `received_at`: Flink would have to buffer each impression's clicks to know which came first. |
| **An impression clicked on two different days**, e.g. 23:59 and 00:01. | Reconciling day D also reads the impression_ids from the last 24 h of D−1, and skips clicks on impressions already seen. | Reconcile each day on its own: the 00:01 click would be counted again, and the recount would disagree with Flink. |
| **Readers see a half-corrected day** while the recount is written. | The recount goes to a staging table, then replaces day D's partition in one step. | Overwrite rows in place with a higher version: a reader could see part of the day corrected and part not. |
| **Which minute a click counts in.** | `received_at` from the NTP-synced Click Service. | The client's timestamp: a skewed or tampered clock moves clicks into other buckets. |
| **Advertisers' timezones** set where hours and days start. | Buckets are stored in UTC; timezones are applied at query time (FR2 step 3). | Rollups per timezone: one copy for every timezone in use. |
| **Expired or badly signed tokens.** | Not counted; sent to a separate topic for fraud analysis. | Drop them: fraud analysis loses its signal. |
| **Target URL changes** while tokens are live. | It applies to impressions served afterward; older tokens (≤ 24 h) keep the URL the user saw. | Look up the current URL on each redirect: a lookup on the redirect path, and a page other than the ad the user saw. |

### Availability (redirect 99.99%, query 99.9%)
- **Kafka has no fallback.** It is assumed highly available (multi-AZ; a write must reach 2 of 3 replicas). In a full outage redirects still work, but clicks unsent after the 5-min retry are dropped and unbilled. Accepted, because it is rare and undercounting favors advertisers.
- **Queries degrade to stale, not errors.** If ClickHouse errors or times out (its p99.9), the Query Service returns the last Redis result (kept 1 h) with `stale: true`, or 503 if there is none.

### Performance
- **Redirect (p99 < 50 ms):** the target URL is in the token, so the redirect needs no lookup, and the wait for Kafka's ack is capped at its p99.9 (~20 ms), so a slow broker can't stall users.
- **Freshness (2 min):** Flink upserts each window as it closes instead of at its checkpoint commit, which would add a checkpoint interval.
- **Query (p95 < 1 s):** pre-aggregated minute, hour and day tables, so a query reads at most tens of thousands of rows instead of raw clicks. A Redis cache (30 s) absorbs repeated dashboard refreshes.

### Scalability (to 100k clicks/s)
The Click and Query Services are stateless and scale out, Kafka takes only 30 MB/s at 10×, and minute rows (~2.5 GB/day) expire after 90 days. What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Hot ad:** one ad at 50k clicks/s would overload one Kafka partition and one Flink subtask. | Kafka is keyed by impression_id, so its clicks spread over all partitions. Flink counts in two stages: by (ad_id, hash(impression_id) mod 16), then summed by ad_id. | Key by ad_id and salt only hot ads: it needs a hot-ads list kept current, and nothing needs per-ad order, since windows use event time. |
| **Backlog after a Flink outage:** Kafka keeps filling while Flink is down. | Flink is provisioned at 3× peak, so a 10-min outage clears in ~5 min; 7-day retention means nothing is lost. | Autoscale Flink on lag: rescaling restarts the job from a checkpoint and takes minutes, so it adds delay just when the backlog builds. |
| **Dedup state:** ~80 GB at 10×, too big for memory. | RocksDB on local SSD, sharded by impression_id. | Keep state on the JVM heap: ~80 GB of heap means long GC pauses and full, slow checkpoints. |
| **ClickHouse inserts:** each INSERT creates a part to merge, ClickHouse wants ~1/s, and Flink emits ~30k rows/s at 10×. | 4 sink subtasks each send one INSERT every 5 s: ~1 INSERT/s. | ClickHouse's `async_insert`: the server would batch instead, taking flush timing, and so freshness, out of the job's control. |
| **Raw log writes:** one S3 PUT per click would cost ~$1,000/day and leave millions of tiny files. | Kafka Connect batches clicks into Parquet files (≤ ~900/hour at 10×, sink memory ≤ ~15 GB), and an hourly job compacts them into ~128 MB files. | The Click Service writing to S3 directly: S3 latency and errors would land on the redirect path. |
| **Reconciliation load:** ~180 GB per run at 10× (a day of clicks plus D−1's impression_ids), on the serving cluster. | One run a day, with capped threads and memory so dashboard queries keep their latency. | Hourly runs: stream bugs show up within an hour, but each run rereads 24 h of impression_ids, ~24× the ID reads. |
