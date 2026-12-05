# Ad Click Aggregator Design Doc

An Ad Click Aggregator collects and aggregates ad clicks so advertisers can track their ads' performance and tune campaigns.

## 1. Functional Requirements
- **FR1** A user clicks an ad and is redirected to the advertiser's website.
- **FR2** Advertisers query click metrics for their ads over a time range, at 1-minute, 1-hour or 1-day granularity.
- **Rule** One click is counted per impression. Repeat clicks on the same ad impression count once.
- **Out of scope:** ad targeting, ad serving, cross-device tracking, offline channels, and advanced click-fraud detection.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Redirect: AP.** It needs only the token. **Ingestion: AP.** Clicks are accepted while Flink or ClickHouse is down and counted later. **Metrics: eventually consistent.** Recent buckets are *provisional* until reconciliation makes them *final*; the API's `final` flag says which, and billing reads only final buckets. |
| **Performance** | Redirect p99 < 50 ms (server side). **Freshness:** a click shows in metrics within 2 min (p99). Query p95 < 1 s. **Final counts:** by 02:00 UTC the next day. |

**Picked**
| Requirement | Target |
|---|---|
| **Fault tolerance** | Every click Kafka acknowledged is counted **exactly once**, despite crashes and retries. |
| **Correctness** | Final counts match a recount from the raw log exactly. Provisional counts are within 0.1%. |
| **Availability** | Redirect 99.99%; metrics query 99.9% |

**Not prioritized:**
- **Durability:** Kafka keeps 3 replicas; the raw log in S3 is the source of truth.
- **Audit:** the raw clicks in S3 settle billing disputes.
- **Security:** advertisers see only their own ads. Click tokens are HMAC-signed (a keyed hash), so they can't be forged or pointed at another site.
- **Low cost:** aggregates are small, and the raw log is ~15 GB/day compressed.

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
  - Up to 10k buckets per page. Cursor, not page number: each page seeks in the sort key instead of skipping earlier rows.
  - Own ads only; `timezone` defaults to the account's; 400 if the range is too long for the granularity.

## 5. Database Schema
| Store / table | Fields |
|---|---|
| Postgres `ads` | ad_id (PK), advertiser_id (index), campaign_id, target_url, status |
| Kafka `clicks` | impression_id (partition key; why: Scalability), ad_id, received_at (server time, UTC), ip, user_agent |
| S3 `raw_clicks` | Kafka fields plus kafka_partition, kafka_offset, as Parquet (a columnar file format). One folder per hour of `received_at` (`date=2026-12-04/hour=13/`) |
| ClickHouse `ad_clicks_1m` | ad_id + minute_ts (sort key; UTC), clicks, version. Partitioned by day, so reconciliation can swap a whole day; TTL 90 days |
| ClickHouse `ad_clicks_1h`, `ad_clicks_1d` | ad_id + hour_ts / day_ts (sort key), clicks. Built by reconciliation; kept for years |
| ClickHouse `reconciled_days` | day (sort key). Days are reconciled in order, so max(day) is the watermark |

**version:** `_1m` is a ReplacingMergeTree: of the rows with the same key, the highest version wins. Flink writes its emit time, so a late update replaces the earlier count.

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
1. The Click Service verifies the HMAC and the 24-h expiry. `target_url` is in the token, so there is no lookup.
2. It produces the click to Kafka (`acks=all`, idempotent producer, so retries don't duplicate), waiting for the ack up to Kafka's p99.9 (~20 ms); past that it redirects anyway while the producer retries in the background for up to 5 min.
3. It returns `302` to `target_url`, counted or not.

**FR2 Query metrics** (`GET /ads/{id}/metrics`)
1. The Query Service checks that the caller owns the ad (ownership cached in memory for 5 min).
2. If Redis has the same query's result from the last 30 s, it returns that. Otherwise it queries ClickHouse and caches the result for 1 h, for the stale fallback.
3. `granularity` picks the table: `_1m` (up to 90 days); `_1h` or `_1d` for reconciled days, plus sums of `_1m` for the rest. Day buckets for a non-UTC timezone are summed from hours (from minutes for 30/45-minute offsets), never from UTC days.
4. It runs `SELECT minute_ts, clicks FROM ad_clicks_1m FINAL WHERE ad_id = ? AND minute_ts BETWEEN …`, one sort-key range scan. `FINAL` hides rows replaced but not yet merged away; on one ad's rows it is cheap.
5. Buckets in days up to max(day) in `reconciled_days` are marked `final`.

**Aggregation pipeline** (keeps FR2 fresh)
1. Flink keys by impression_id and keeps the first click per impression for 24 h. One impression's clicks share a Kafka partition, so this is the lowest-offset click.
2. It counts in 1-minute event-time windows (by when the click happened), in two stages so a hot ad isn't one hot key (see Scalability). A window first emits 30 s after its minute ends (the watermark, the slowest partition's), so a click shows within ~1.5 min; a partition with no clicks for 1 min is left out (Flink's idleness), so it can't stall every window. After that, the window stays open 5 more minutes, matching the producer's 5-min retry (FR1 step 2): a late click still updates it, and it emits its new total; later ones are counted only by reconciliation.
3. Each window emits its **full total** for (ad_id, minute), upserted into ClickHouse in batches: one INSERT every 5 s or 50k rows. The sink skips days already in `reconciled_days`, so a Kafka replay (after a bug fix or an old checkpoint) can't overwrite final counts.
4. Reconciliation, SQL in ClickHouse over the S3 files (`s3()`), is a second implementation, so a stream bug shows up as a mismatch. At 00:30 UTC it recounts day D, whose clicks are all in S3 and past Flink's watermark by then. It keeps the lowest-offset click per impression, skipping impressions seen in the last 24 h of D−1, writes the counts to a staging table, and alerts if the day's total differs from the stream's by more than 0.1%. It then swaps day D's `_1m` partition for the staging table, rebuilds D's `_1h` and `_1d` rows from `_1m` (not materialized views: a view adds every insert, so a window emitted as 100 then 101 would add 201 to the hour), and records D in `reconciled_days`. Last, since it has just read all of D's raw files, it writes them back as ~128 MB Parquet files in the same hour folders (named by part number, so a rerun overwrites them) and only then deletes the small ones.

**Raw-log pipeline** (feeds reconciliation)
1. Up to 64 sink tasks (one per Kafka partition) buffer clicks per hour folder.
2. A file closes every 5 min or at 400k records and is uploaded as Parquet; only then are the offsets committed.
3. The daily reconciliation compacts each day's files (aggregation step 4); no separate job.

## 8. Deep Dive

### Component tech choices
- **Click buffer: Kafka, not writing straight to ClickHouse.** A durable 7-day log lets Flink, the S3 sink and replays each read every click on their own.
- **Stream processing: Flink, not dedup in ClickHouse.** ClickHouse removes duplicates only when it merges parts, so exact counts would need `FINAL` or `uniqExact` over raw clicks on every query.
- **Aggregates: ClickHouse, not Cassandra or Druid/Pinot.** Cassandra has no group-by, so rollups and timezone sums would move into application code. Druid and Pinot fit the queries too, but ClickHouse can also read S3 and swap partitions in SQL, so reconciliation needs no other system.
- **Raw log: S3, not ClickHouse or Cassandra.** Years of raw clicks (~55 TB/year at 10×) cost far less in S3 than on replicated SSDs, the source of truth must not share ClickHouse's failures, and Cassandra is built for key lookups, not day-long scans.
- **S3 writer: Kafka Connect, not Flink's FileSink.** The raw log must not depend on the job it checks.
- **Reconciliation: ClickHouse reading S3, not Spark.** A run reads well under 1 TB, so Spark would be one more system for no gain.
- **Query cache: Redis, not none or ClickHouse's query cache.** Without one, every dashboard refresh hits ClickHouse (10k QPS at 10×). ClickHouse's cache is per server and gone when ClickHouse is down, exactly when the stale fallback needs it.
- **Ad metadata: Postgres, not NoSQL.** Small and relational.

### Fault tolerance (exactly-once counting)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Duplicate click** (producer retry, double click): counted twice. | Idempotent producer, plus Flink dedup by impression_id for 24 h, the token's lifetime. | Dedup by IP and ad: many users share one IP behind NAT. Kafka transactions alone: they don't stop a user's double click. Redis `SETNX` at the Click Service: marking an impression seen and writing to Kafka can't be one step, so a crash between them loses or doubles a click; it also puts Redis on the redirect path. |
| **Click Service crashes while a produce is still retrying:** a few clicks lost. | Accepted: it needs a crash inside a rare sub-second window. | Spool each click to local disk first: an fsync on every redirect. |
| **Kafka unreachable past the 5-min retry:** click dropped, unbilled. | Log it with its impression_id for backfill. Page when `click_events_dropped_total` > 0 for 1 min. | Retry forever: unbounded memory on every Click Service host during an outage. |
| **Flink crash:** events since the last checkpoint replay. | Offsets and state restore together; re-emitted windows overwrite the same row. | A two-phase-commit sink: it would hold results until each checkpoint (see Performance), and idempotent upserts already make replays safe. |
| **ClickHouse write fails:** window result missing. | Retry with backoff; after 5 failures, restart from the checkpoint. Page when Flink lag > 10 min. | Skip the window and let reconciliation fix it: provisional counts would be wrong until the next day. |
| **Kafka replay after a day is final:** stream rows overwrite final counts. | The sink skips reconciled days (aggregation step 3). | Block replays: replays are how stream bugs get fixed. |
| **S3 sink crash:** buffered clicks not in S3. | Re-reads from the last committed offset; clicks written twice are dropped by reconciliation's dedup. Alert when sink lag > 15 min. | Exactly-once files (named by offset, never cut by wall-clock time): extra rules for duplicates the recount already removes. |

The backstop for every row is the recount from S3: if the stream has any bug, counts still converge to the raw log.

### Correctness (counting rules with no failures)
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Flink and reconciliation pick different clicks** of one impression. | Both keep the lowest-offset click. | Keep the earliest `received_at`: Flink would have to buffer each impression's clicks. |
| **An impression clicked on two days**, e.g. 23:59 and 00:01. | Reconciling day D also reads the impression_ids from the last 24 h of D−1. | Reconcile each day on its own: the 00:01 click would be counted again, and the recount would disagree with Flink. |
| **Readers see a half-corrected day.** | The recount goes to a staging table, then replaces day D's partition in one step. | Overwrite rows with a higher version: a reader could see part of the day corrected and part not. |
| **Which minute a click counts in.** | `received_at` from the NTP-synced Click Service. | The client's timestamp: a skewed or tampered clock moves clicks into other buckets. |
| **Advertisers' timezones** set where hours and days start. | Buckets are stored in UTC; timezones are applied at query time (FR2 step 3). | Rollups per timezone: one copy for every timezone in use. |

### Availability (redirect 99.99%, query 99.9%)
- **Kafka has no fallback.** Assumed highly available (multi-AZ, 2 of 3 replicas per write). In a full outage redirects work but clicks are dropped after the 5-min retry: rare, and undercounting favors advertisers.
- **Queries degrade to stale, not errors.** If ClickHouse errors or times out (its p99.9), the Query Service returns the last Redis result (kept 1 h) with `stale: true`, or 503 if there is none.

### Performance
- **Redirect (p99 < 50 ms):** no lookup, and a capped Kafka wait (FR1 steps 1–2).
- **Freshness (2 min):** Flink upserts each window as it closes instead of at its checkpoint commit, which would add a checkpoint interval.
- **Query (p95 < 1 s):** pre-aggregated tables, so a query reads at most tens of thousands of rows instead of raw clicks; Redis absorbs repeated dashboard refreshes.

### Scalability (to 100k clicks/s)
Stateless services scale out, Kafka takes only 30 MB/s at 10×, and minute rows (~2.5 GB/day) expire after 90 days. What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Hot ad:** one ad at 50k clicks/s would overload one Kafka partition and one Flink subtask. | Kafka is keyed by impression_id, spreading its clicks over all partitions. Flink counts by (ad_id, hash(impression_id) mod 16), then sums by ad_id. | Key by ad_id and salt only hot ads: it needs a current hot-ads list, and event-time windows need no per-ad order. |
| **Kafka partition count:** adding partitions later remaps impression_ids, so one impression's clicks can land in two partitions, whose offsets can't be compared. Flink and reconciliation may then count it in different minutes, so final counts move away from provisional ones without a bug. | 64 partitions from the start, sized for 10× (~0.5 MB/s each). | Start small and add partitions as traffic grows: hits the remap above. |
| **Backlog after a Flink outage.** | Flink is provisioned at 3× peak, so a 10-min outage clears in ~5 min. | Autoscale Flink on lag: rescaling restarts the job and takes minutes, adding delay just when the backlog builds. |
| **Dedup state:** ~80 GB at 10×. | RocksDB on local SSD, sharded by impression_id. | The JVM heap: ~80 GB of heap means long GC pauses and slow checkpoints. |
| **ClickHouse inserts:** each INSERT creates a part to merge, ClickHouse wants ~1/s, and Flink emits ~30k rows/s at 10×. | 4 sink subtasks each send one INSERT every 5 s: ~1 INSERT/s. | ClickHouse's `async_insert`: the server would decide flush timing, and so freshness. |
| **Raw log writes:** one S3 PUT per click would cost ~$1,000/day and leave millions of tiny files. | Kafka Connect batches clicks into Parquet files (≤ ~900/hour at 10×, sink memory ≤ ~15 GB), compacted daily by reconciliation. | The Click Service writing to S3 directly: S3 latency and errors would land on the redirect path. |
| **Reconciliation load:** per run at 10×, ~180 GB read (a day of clicks plus D−1's impression_ids) and ~150 GB of compacted files written, on the serving cluster. | One run a day, with capped threads and memory so dashboard queries keep their latency. | Reconcile hourly: a stream bug would show up within an hour instead of the next day, but to dedup across hours each run must reread the past 24 h of impression_ids, so a day's runs read ~24× as many IDs. |
