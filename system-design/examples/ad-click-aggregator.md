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
| **Consistency vs. availability** | **Redirect: AP.** It never waits on counting. **Ingestion: AP.** Clicks are accepted even when Flink or ClickHouse is down, then counted later. **Metrics: eventually consistent.** Recent minutes are *provisional*; counts become *final* after reconciliation. |
| **Performance** | Redirect p99 < 50 ms (server side). **Freshness:** a click shows in metrics within 2 min (p99). Query p95 < 1 s. |

**Picked**
| Requirement | Target |
|---|---|
| **Availability** | Redirect 99.99%; metrics query 99.9% |
| **Fault tolerance** | Every click Kafka acknowledged is counted **exactly once**, despite crashes and retries. |
| **Correctness** | Final counts match a recount from the raw log exactly. Provisional counts are within 0.1%. |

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
| Endpoint | FR | Notes |
|---|---|---|
| `GET /click-redirect?token=<click_token>` | FR1 | The token is signed when the ad is served: `{impression_id, ad_id, target_url, issued_at}` plus an HMAC. Returns `302 Location: target_url`. An expired token is redirected but not counted; a bad signature gets 400, because its URL can't be trusted. |
| `GET /ads/{ad_id}/metrics?from&to&granularity=1m\|1h\|1d&timezone` | FR2 | `timezone` is an IANA name (e.g. `America/New_York`) that sets where hour and day buckets start; defaults to the account's. Own ads only. Returns `{buckets:[{bucket_start, clicks, final}], stale}`: `final` means reconciled, `stale` means served from cache because ClickHouse timed out. Paginated past 10k buckets; 400 if the range is too long for the granularity. |

## 5. Database Schema
- **Postgres** holds ad metadata: small and relational. The Query Service checks ad ownership in it; ad serving reads `target_url` from it to sign tokens.
- **Kafka** is the durable click buffer, retained 7 days for replay.
- **S3 (Parquet, a columnar file format)** holds the raw click log, the source of truth for reconciliation.
- **ClickHouse** holds the aggregates: fast time-range scans, and idempotent upserts (ReplacingMergeTree: of the rows with the same key, the one with the highest `version` wins).

| Store / table | Fields | Key |
|---|---|---|
| Postgres `ads` | ad_id, advertiser_id, campaign_id, target_url, status | PK ad_id; index on advertiser_id |
| Kafka `clicks` | impression_id, ad_id, received_at (server time, UTC), ip, user_agent | partition key: impression_id (why: Scalability) |
| S3 `raw_clicks` | Kafka fields plus kafka_partition, kafka_offset | one folder per date and hour (`date=2026-12-04/hour=13/`) |
| ClickHouse `ad_clicks_1m` | ad_id, minute_ts (start of the UTC minute), clicks, version | ORDER BY (ad_id, minute_ts); partitioned by day; TTL 90 days |
| ClickHouse `ad_clicks_1h`, `ad_clicks_1d` | ad_id, hour_ts / day_ts, clicks, version | rebuilt after reconciliation (aggregation step 4); kept for years |
| ClickHouse `reconciled_hours` | hour_ts | hours are reconciled in order, so max(hour_ts) is the watermark |

**version:** Flink writes its emit time in ms; reconciliation writes its run time + 2^62. A reconciled row always wins, even over a later Kafka replay.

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
  S3 --> B[Reconciliation SQL<br/>ClickHouse reads S3<br/>hourly + nightly]
  B --> CH
  A[Advertiser] --> QS[Query Service]
  QS --> RC[(Redis cache)]
  QS --> CH
  QS --> PG[(Postgres ads)]
```
- **Click Service:** stateless. Verifies the token, sends the click to Kafka, and redirects to the URL inside the token.
- **Flink:** dedups by impression_id, then counts clicks per ad in 1-minute event-time windows (by when the click happened, not when it was processed).
- **Kafka Connect S3 sink:** batches raw clicks into Parquet files.
- **Reconciliation:** hourly and nightly SQL in ClickHouse that recounts from the S3 files (`s3()` table function) and corrects the aggregates, making them final. It is a separate implementation from Flink, so a stream bug shows up as a mismatch.
- **Query Service:** checks ownership, picks the table, and caches results in Redis.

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
5. Buckets that end by the watermark (max(hour_ts) in `reconciled_hours` + 1 h) are marked `final`.

**Aggregation pipeline** (keeps FR2 fresh)
1. Flink keys by impression_id and keeps the first click per impression (24 h state). One impression's clicks share a Kafka partition and arrive in offset order, so this is the lowest-offset click.
2. It counts in 1-minute event-time windows, in two stages so a hot ad isn't one hot key: by (ad_id, hash(impression_id) mod 16), then summed by ad_id. The watermark (the point after which a window counts as complete) trails by 30 s; events up to 5 min late still update their window, and later ones are left to reconciliation.
3. Each window emits its **full total** for (ad_id, minute), upserted into ClickHouse in batches: one INSERT every 5 s or 50k rows.
4. Reconciliation recounts hour H at ~H+1:15: clicks received in H reach Kafka by H+1:05 (the producer's 5-min retry limit) and are in S3 within one more 5-min file. It keeps the lowest-offset click per impression (Flink's rule), overwrites buckets that differ, and alerts if the difference is above 0.1%. It then rebuilds hour H in `_1h` with `INSERT … SELECT sum(clicks) … FROM ad_clicks_1m FINAL` and records H in `reconciled_hours`. The nightly run rechecks the whole previous day and rebuilds `_1d`. Rollups are not materialized views, because a view would add every upsert again.

**Raw-log pipeline** (feeds reconciliation)
1. Up to 64 sink tasks (one per Kafka partition) buffer clicks per hour folder, chosen by `received_at`.
2. A file closes at 5 min of record time or 400k records, is uploaded as Parquet, and only then are the offsets committed.
3. Files are named by partition and start offset and never cut by wall-clock time, so a replay after a crash rewrites the same files: no loss, no duplicates.
4. An hourly job compacts each hour folder into ~128 MB files.

## 8. Deep Dive

### Consistency vs. availability
- **Redirect** depends only on the token, so it works with Postgres, Flink and ClickHouse down.
- **Counts** are provisional from the stream within 2 min and final after the recount. The `final` flag says which, and billing reads only final buckets.

### Performance
- **Redirect:** HMAC check in µs, no lookup, Kafka ack p99 ~5 ms, capped at ~20 ms: well under 50 ms.
- **Freshness:** 60 s window + 30 s watermark + ≤ 5 s batch + insert ≈ 100 s, under 2 min. Windows are upserted as they close, not at Flink's checkpoint commit, which would add a checkpoint interval.
- **Query:** at most 43k rows (30 days of minutes) from one sort-key range; longer ranges read rollups; repeats hit Redis.
- **Why Redis, not ClickHouse's query cache:** that cache is per server, a hit still takes a ClickHouse query slot, and it is gone when ClickHouse is down, which is when the stale fallback needs it.

### Scalability (to 100k clicks/s)
- **Services and Kafka:** both services are stateless and scale out. Kafka at 10× takes 30 MB/s, so its 64+ partitions are sized for Flink parallelism, not bandwidth.
- **Hot ad (50k clicks/s):** Kafka spreads it over all partitions and sink tasks; Flink's two-stage count leaves at most 16 rows per ad per minute for the final sum; ClickHouse still gets one row per (ad, minute); Redis absorbs its dashboard traffic.
- **Flink catch-up:** at 3× peak capacity it clears a 10-min outage's backlog in ~5 min; 7-day Kafka retention means no outage loses data.
- **Flink state:** dedup state is ~8 GB today, ~80 GB at 10×, in RocksDB on SSD.
- **ClickHouse inserts:** each INSERT creates a part that must be merged, and ClickHouse wants about one per second. 4 sink subtasks each inserting every 5 s keep it at ~1/s even at 10× (~30k rows/s, ~37k rows per INSERT).
- **ClickHouse storage:** minute rows are ~2.5 GB/day and expire after 90 days; only rollups grow.
- **S3 writes:** one PUT per click would cost ~$1,000/day; batching gives ≤ ~900 files/hour at 10×, and compaction turns a peak hour's ~770 small files into ~21. Sink memory peaks at ~15 GB across the cluster at 10×, capped by the 400k-record limit.
- **Reconciliation:** ~600 MB per hourly run and ~15 GB nightly (~150 GB at 10×), on the serving cluster with capped threads and memory, nightly off-peak.

Tradeoffs:
- **Kafka key impression_id, not ad_id:** ad_id would put a hot ad on one partition, and nothing needs per-ad order since windows use event time.
- **Batching in Flink, not ClickHouse's `async_insert`:** it keeps flush timing, and so freshness, under the job's control.
- **Raw log in S3, not a ClickHouse table or Cassandra:** the source of truth must not share ClickHouse's failures, and years of raw clicks (~55 TB/year at 10×) cost far less in S3 than on replicated SSDs. Add a short-TTL raw ClickHouse table only if advertisers need ad-hoc slicing by raw fields.
- **Kafka Connect, not Flink's FileSink:** the raw log must not depend on the job it checks.
- **ClickHouse reads S3, not Spark:** a run reads well under 1 TB (~150 GB nightly at 10×), so Spark would be one more system for no gain.

### Availability (redirect 99.99%, query 99.9%)
- **Kafka is assumed highly available** (multi-AZ; a write must reach 2 of 3 replicas), with no fallback. In a full outage redirects still work, and clicks unsent after the 5-min retry are dropped and unbilled. Undercounting favors advertisers, so this is accepted for a rare event.
- **Postgres is assumed highly available** (managed Multi-AZ, ~99.95%). Only queries use it, and the 5-min ownership cache rides out a 1–2 min failover. The cost: an ownership change takes up to 5 min to apply.
- **Click Service:** stateless, multi-AZ behind the load balancer.
- **ClickHouse:** 2 replicas per shard. On an error or a timeout (its p99.9), the Query Service returns the last Redis result (kept 1 h) with `stale: true`, or 503 if there is none.

### Fault tolerance (exactly-once counting)
- **Why dedup in Flink, not ClickHouse:** ClickHouse removes duplicates only when it merges parts, so exact counts would need `FINAL` or `uniqExact` over raw clicks on every query.

| Failure | Effect | Handling |
|---|---|---|
| Duplicate click (producer retry, double click, user retry after a crash) | Counted twice | Idempotent producer, plus Flink dedup by impression_id |
| Click Service crashes while a slow produce is still retrying | A few clicks lost | Accepted: needs a crash inside a rare sub-second window |
| Kafka unreachable past the 5-min retry | Click dropped, unbilled | Log it with its impression_id for manual backfill. Page when `click_events_dropped_total` > 0 for 1 min; warn earlier on producer errors. |
| Flink crash | Replays since the last checkpoint | Offsets and state restore together; re-emitted windows overwrite the same row |
| ClickHouse write fails | Window result missing | Retry with backoff and jitter; after 5 failures, restart from the checkpoint. Warn when Flink lag > 2 min for 5 min; page when > 10 min. |
| Kafka replay after buckets are final | Stream rows overwrite final counts | Reconciled versions always win (see version) |
| S3 sink crash | Buffered clicks not in S3 | Re-reads from uncommitted offsets and rewrites the same files. Alert when sink lag > 15 min, since reconciliation waits on it. |
| Malformed event | Job crash loop | DLQ (dead-letter queue) topic and alert |
| Event over 5 min late | Missing from provisional counts | Counted by reconciliation |

The backstop for every row is the recount from S3: if the stream has any bug, counts still converge to the raw log.

### Correctness (counting rules with no failures)
- **One click per impression:** impression_ids come from signed tokens, so clients can't invent them, and the 24 h dedup matches the token's lifetime. Flink and reconciliation keep the same click (aggregation step 1), so they differ only on a bug.
- **Server event time:** buckets use `received_at` from NTP-synced Click Services, so client clocks can't move a click between buckets.
- **UTC storage:** buckets are stored in UTC; timezones are applied at query time (FR2 step 3).
- **Invalid tokens:** expired and badly signed tokens go to a separate topic for fraud analysis.
- **URL changes** apply to impressions served afterward; older tokens (≤ 24 h) keep the URL the user saw.
