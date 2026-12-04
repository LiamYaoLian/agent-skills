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
| **Consistency vs. availability** | **Redirect: AP.** It never waits on counting. **Ingestion: AP.** Clicks are accepted even when Flink or ClickHouse is down, then counted later. **Metrics: eventually consistent.** Recent minutes are marked *provisional*; counts become *final* after reconciliation. |
| **Performance** | Redirect p99 < 50 ms (server side). **Freshness:** a click shows in metrics within 2 min (p99). Query p95 < 1 s. |

**Picked**
| Requirement | Target |
|---|---|
| **Availability** | Redirect 99.99%; metrics query 99.9% |
| **Fault tolerance** | Every click Kafka acknowledged is counted **exactly once**, despite crashes and retries. |
| **Correctness** | Final counts match a recount from the raw log exactly. Provisional counts are within 0.1%. |

**Not prioritized:**
- **Durability:** covered under fault tolerance. Kafka keeps 3 replicas of every message, and the raw log in S3 is the source of truth.
- **Audit:** the raw clicks retained in S3 settle billing disputes. No separate audit trail.
- **Security:** advertisers can only see their own ads, and click tokens are HMAC-signed (a keyed hash, so they can't be forged), which also stops the redirect from being pointed at another site. Fraud ML is out of scope.
- **Fairness:** per-advertiser rate limits on queries.
- **Low cost:** aggregates are small, and the raw log is 200M × 300 B ≈ 60 GB/day, ~15 GB/day compressed in S3.

## 3. Constraints
- **Ads:** 10M active ads.
- **Clicks:** 10k/s peak, ~2k/s average (~200M/day).
- **Raw click event:** ~300 B (IDs, timestamp, IP, user agent).
- **Queries:** ~1k QPS from advertiser dashboards.
- **Retention:** minute-level metrics for 90 days; hourly and daily for years.
- **Growth:** design for 10× peak (100k clicks/s) without a redesign.

## 4. API
| Endpoint | FR | Notes |
|---|---|---|
| `GET /click-redirect?token=<click_token>` | FR1 | The token is signed when the ad is served: `{impression_id, ad_id, target_url, issued_at}` plus an HMAC. Returns `302 Location: target_url`. An expired token is still redirected but not counted; a token with a bad signature gets 400, because its URL can't be trusted. |
| `GET /ads/{ad_id}/metrics?from&to&granularity=1m\|1h\|1d&timezone` | FR2 | `timezone` is an IANA name (e.g. `America/New_York`) and sets where hour and day buckets start; defaults to the account's timezone. Advertiser auth, own ads only. Returns `{buckets:[{bucket_start, clicks, final: bool}], stale: bool}`: `final` is true when the bucket ends at or before the reconciliation watermark (see `reconciled_hours`); `stale` is true when ClickHouse timed out and a cached result was served. Paginated past 10k buckets. 400 if the range is too long for the granularity. |

## 5. Database Schema
- **Postgres** holds ad metadata. It is small and relational. The Query Service reads it to check ad ownership, and ad serving reads `target_url` from it when signing click tokens.
- **Kafka** is the durable click buffer, retained 7 days so data can be replayed.
- **S3 (Parquet, a columnar file format)** holds the raw click log, the source of truth for reconciliation.
- **ClickHouse** holds the aggregates. Time-range scans and rollups (pre-summed hourly and daily totals) are fast, and upserts are idempotent (ReplacingMergeTree: of the rows with the same key, the one with the highest version wins).

| Store / table | Fields | Key |
|---|---|---|
| Postgres `ads` | ad_id, advertiser_id, campaign_id, target_url, status | PK ad_id; index on advertiser_id |
| Kafka `clicks` | impression_id, ad_id, received_at (server time, UTC), ip, user_agent | partition key: impression_id, which spreads every ad, hot or not, evenly and keeps one impression's clicks in one partition, in order |
| S3 `raw_clicks` | same fields as Kafka, plus kafka_partition and kafka_offset (added by the sink) | one folder per date and hour (`date=2026-12-04/hour=13/`) |
| ClickHouse `ad_clicks_1m` | ad_id, minute_ts (start of the UTC minute), clicks, version (UInt64: Flink writes its emit time in ms; reconciliation writes its run time + 2^62, so a reconciled row always beats a stream row, and a newer run beats an older one) | ReplacingMergeTree(version); ORDER BY (ad_id, minute_ts) (the sort key); partitioned by day; TTL 90 days |
| ClickHouse `ad_clicks_1h`, `ad_clicks_1d` | ad_id, hour_ts / day_ts, clicks, version | ReplacingMergeTree(version); rebuilt from `_1m FINAL` after reconciliation, never by a materialized view (see the aggregation pipeline); kept for years |
| ClickHouse `reconciled_hours` | hour_ts, reconciled_at | ORDER BY hour_ts. The reconciliation watermark is max(hour_ts), since hours are reconciled in order |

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
- **Click Service:** stateless, with no database. Verifies the token, logs the click, and redirects to the URL inside the token.
- **Flink:** dedups by impression_id, then counts clicks in 1-minute event-time windows (bucketed by when the click happened, not when it was processed).
- **Kafka Connect S3 sink:** batches raw clicks into Parquet files in S3 (see the raw-log pipeline below).
- **Reconciliation:** scheduled SQL in ClickHouse that reads the Parquet files straight from S3 (`s3()` table function), recomputes counts, corrects the aggregates, rebuilds the affected rollups and records the hour in `reconciled_hours`, which turns provisional counts final. It is a separate implementation from the Flink job, so a bug in the stream still shows up as a mismatch.
- **Query Service:** checks authorization (ad ownership cached in memory for 5 min), picks the table by granularity, and caches results in Redis (fresh for 30 s, kept 1 h as a fallback).

## 7. How Each Functional Requirement Works
**FR1 Click and redirect** (`GET /click-redirect?token=…`)
1. The Click Service verifies the HMAC and expiry (24 h).
2. It takes `target_url` from the token, so the redirect needs no lookup and has no cache to miss.
3. It produces `{impression_id, ad_id, received_at, ip, user_agent}` (~300 B) to Kafka (`acks=all`: acknowledged only once all in-sync replicas have it; idempotent producer: Kafka drops the producer's own retried duplicates) and waits for the ack up to Kafka's measured p99.9 (est. ~20 ms). If the wait times out, it redirects anyway and the producer keeps retrying in the background for up to 5 min (`delivery.timeout.ms`, the producer's total retry budget per event).
4. It returns `302` to `target_url`, whether or not the click was counted.

**FR2 Query metrics** (`GET /ads/{id}/metrics`)
1. The Query Service checks that the ad belongs to the caller (ad → advertiser, cached in memory for 5 min).
2. It picks the table from `granularity`: `1m` reads `ad_clicks_1m` (ranges up to its 90-day retention, otherwise 400); `1h` reads `ad_clicks_1h` for rolled-up hours plus sums of `_1m` rows for the newer hours; `1d` reads `ad_clicks_1d` the same way, with `_1h` and `_1m` for recent days. For a non-UTC timezone, day buckets are built from `1h` (or from `1m` for 30/45-minute offsets).
3. If Redis has a result for the same query younger than 30 s, it returns that. Otherwise it queries ClickHouse and caches the result for 1 h.
4. It runs `SELECT minute_ts, clicks FROM ad_clicks_1m FINAL WHERE ad_id = ? AND minute_ts BETWEEN …` (or `hour_ts` / `day_ts`). `FINAL` keeps only the highest version of each (ad_id, minute) row, since a replaced row can linger until a background merge; on one ad's pre-aggregated rows it is cheap. This is a single range scan on the sort key.
5. It returns the buckets. `final` is true for buckets that end at or before the watermark, max(hour_ts) in `reconciled_hours` + 1 h (cached for 1 min).

**Aggregation pipeline** (keeps FR2 fresh)
1. Flink keys by impression_id and keeps only the first click it sees per impression (keyed state with a 24 h TTL). All clicks of one impression are in one Kafka partition and arrive in offset order, so the first one seen is the one with the lowest Kafka offset.
2. It counts in 1-minute tumbling **event-time** windows, in two stages so a hot ad isn't one hot key: first keyed by (ad_id, hash(impression_id) mod 16), then summed by ad_id. The watermark (the point after which a window counts as complete) trails by 30 s, and events up to 5 minutes late are still accepted.
3. Each window emits the **full total** for (ad_id, minute), which is upserted into ClickHouse with its emit time as version. The sink batches these rows: one INSERT every 5 s or 50k rows (see Scalability). Events later than 5 minutes are dropped from the stream; the S3 sink has them anyway, so reconciliation counts them.
4. Reconciliation recomputes from S3 hourly for recent data and nightly for the full previous day, applying the same rule as Flink: per impression, keep the click with the lowest Kafka offset (S3 rows carry it) and count it in that click's minute. Hour H is recomputed at about H+1:15, once the sink's committed offsets show every click up to H+1:05 (5 min lateness plus 5 min file rotation) is in S3. It overwrites any bucket that differs (with a version above any stream row) and alerts if the difference is above 0.1%. It then rebuilds hour H in `ad_clicks_1h` with `INSERT … SELECT ad_id, toStartOfHour(minute_ts), sum(clicks) … FROM ad_clicks_1m FINAL`, and records H in `reconciled_hours`, which makes its buckets final. Hours are reconciled in order. The nightly run rebuilds any hour it changed, then the day's `ad_clicks_1d` row, the same way. Rollups are never materialized views: a view adds every inserted row, so each upsert of a minute would be counted again.

**Raw-log pipeline** (feeds reconciliation)
1. Kafka Connect runs up to 64 sink tasks, one per Kafka partition at most (each partition is read by a single task, so extra tasks would sit idle). Each task buffers clicks per partition and per hour folder. The folder comes from `received_at`, so a late click lands in its own hour.
2. A file closes after 5 min of record time (`rotate.interval.ms`) or 400k records (~120 MB raw, `flush.size`), whichever comes first, and is uploaded as Parquet.
3. Kafka offsets are committed only after the upload. File names are `clicks+<partition>+<start offset>.parquet`, so a replay after a crash rewrites the same files: no loss and no duplicates. Files are never cut by wall-clock time (`rotate.schedule.interval.ms`): a replay runs at another time and speed, so it would cut at different offsets, and a file from the first run whose start offset the replay never reproduces would stay in S3 and duplicate records.
4. An hourly ClickHouse job compacts each hour folder into ~128 MB files (`INSERT INTO FUNCTION s3(…) SELECT * FROM s3(…)`).

## 8. Deep Dive

### Consistency vs. availability
- **Redirect:** depends only on the token. Postgres, Flink and ClickHouse can be down and redirects still work.
- **Two levels of consistency for counts:**
  - **Provisional** counts come from the stream within 2 minutes.
  - **Final** counts come from the batch recount of the raw log.
  - The API exposes the difference (`final` flag), so advertisers and billing know which numbers are settled.
- **Billing reads only final buckets.**

### Performance
- **Redirect budget:** HMAC check in µs, no lookup, Kafka ack p99 ~5 ms, capped at Kafka's p99.9 (~20 ms). Even at the cap that is well under 50 ms.
- **Freshness budget:** 60 s window + 30 s watermark + ≤ 5 s batch wait + a few seconds of insert ≈ 100 s, under the 2-minute target. Windows are written as idempotent upserts as they close, rather than waiting for Flink's exactly-once checkpoint commit, which would add a checkpoint interval.
- **Query:** reads are pre-aggregated, so 30 days at 1-minute granularity is at most 43k rows from one sort-key range. Longer ranges read rollups. Dashboard refreshes hit the Redis cache (30 s).
- **Why Redis, not ClickHouse's own query cache:** ClickHouse's cache is per server, so each replica warms its own and a hit still takes one of ClickHouse's concurrent-query slots. It is also gone when ClickHouse is slow or down, exactly when the stale fallback needs it. Redis is shared by every Query Service instance and lives outside ClickHouse. The cost is one more system; if Redis is down, queries go straight to ClickHouse.

### Scalability (to 100k clicks/s)
- **Stateless and partitioned:** the Click Service and Query Service scale horizontally. At 10× peak, Kafka ingests 100k/s × 300 B = 30 MB/s, which is small for Kafka, so partitions (64+) are sized for Flink parallelism, not bandwidth.
- **Bottleneck 1: hot ad.** One ad can get 50k clicks/s. Following that key through every tier:
  - **Kafka and the S3 sink:** the partition key is impression_id, so a hot ad's clicks spread over all partitions like any other ad's. No hot-ads list is needed.
  - **Flink:** dedup is keyed by impression_id, so it is even too. Only counting per ad has a hot key, so it runs in two stages: per (ad_id, hash(impression_id) mod 16) per minute, then a sum by ad_id that sees at most 16 rows per ad per minute.
  - **ClickHouse:** still one row per (ad, minute), so there is no write hotspot.
  - **Query:** the Redis cache absorbs dashboard traffic for a popular ad.
- **Why the Kafka key is impression_id, not ad_id:** ad_id would put a hot ad on one partition and need a hot-ads list to salt it. Nothing needs per-ad order, since windows use event time, and impression_id keeps one impression's clicks in one partition, in order, so Flink and reconciliation pick the same click.
- **Bottleneck 2: catching up after Flink stops.** While Flink is down, Kafka keeps filling. When Flink restarts, it must process the backlog and keep up with new clicks at the same time. Provisioning it at 3× peak throughput clears a 10-minute outage in about 5 minutes. With 7 days of Kafka retention, no outage loses data.
- **Bottleneck 3: state and storage growth.** Dedup state is 24 h × 200M clicks × ~40 B ≈ 8 GB today and ~80 GB at 10×, which Flink keeps in RocksDB (an embedded on-disk key-value store) on SSD, sharded by impression_id. Minute rows are at most one per (ad, minute) with clicks, realistically ~50M/day × ~50 B ≈ 2.5 GB/day; they expire after 90 days, and only the rollups grow without limit.
- **Bottleneck 4: writing the raw log to S3.** Batching removes the per-click cost: one PUT per click would be 200M PUTs/day (~$1,000/day) and over S3's ~3,500 PUT/s per prefix at peak. With batching:
  - **Request rate:** time rotation gives ~64 × 12 ≈ 770 files/hour today. At 10× a partition reaches 400k records in ~4.3 min, so `flush.size` closes files first: ~64 × 14 ≈ 900 files/hour, still far under S3's limits.
  - **Sink memory:** an open file buffers up to 5 min or 400k records. At 10× that is ~120 MB raw per open file, and near an hour boundary a partition has two open (current and previous hour), so ≤ ~15 GB across the Connect cluster. `flush.size` is what caps it.
  - **Throughput:** 10× is 30 MB/s raw, mostly Parquet-encoding CPU; the sink scales out to 64 tasks, one per Kafka partition. The key is impression_id, so every task gets an even share.
  - **Small files:** at today's peak a 5-min file is only ~3.5 MB compressed, so a peak hour is ~770 files totaling ~2.7 GB. The hourly compaction rewrites them into ~21 files of ~128 MB (~4 at the average rate).
- **Bottleneck 5: inserts into ClickHouse.** Every INSERT creates a new part (a sorted file on disk) that background merges must combine; ClickHouse advises about one INSERT per second per table, each with thousands of rows, and rejects inserts once a partition has too many unmerged parts. Flink emits one row per (ad, minute) with clicks: ~600 rows/s on average (~50M/day), ~3k/s at peak, and at most ~30k/s at 10×. So:
  - **Batching:** the ClickHouse sink runs with parallelism 4, and each subtask sends one INSERT every 5 s or 50k rows, whichever comes first: ≤ ~1 INSERT/s in total. At 10× an INSERT carries ~37k rows (30k/s × 5 s ÷ 4), under the 50k cap, so the rate stays ~1/s.
  - **Late updates and replays** add rows, not INSERTs: they ride in the same batches.
  - **Why batch in Flink, not with ClickHouse's `async_insert`:** the server-side buffer would also batch, but batching in the sink keeps the flush timing, and so the freshness budget, under the job's control.
- **Why raw clicks go to S3, not a ClickHouse table:** reconciliation checks ClickHouse's aggregates, so its source of truth must not share ClickHouse's failures (a dropped table, a bad upgrade). Years of raw clicks (~5.5 TB/year, ~55 TB at 10×) cost far less in S3 than on replicated ClickHouse SSDs, and 10k–100k inserts/s plus their merges stay off the serving cluster. Deterministic file names make the sink exactly-once, and Parquet is readable by any engine. Cassandra would cost more still (3 replicas on SSD) and is built for key lookups, while reconciliation scans whole hours. A raw ClickHouse table with a short TTL would be worth adding only if advertisers needed ad-hoc slicing by raw fields (country, device).
- **Why Kafka Connect writes S3, not Flink's FileSink:** the raw log must not depend on the job it checks. With FileSink, a Flink bug, outage or redeploy would also stop or corrupt the source of truth; Kafka Connect reads Kafka on its own. The cost is one more system to run.
- **Why ClickHouse reads S3 instead of Spark:** the batch input is small (~15 GB/day compressed, ~150 GB at 10×), so a separate Spark cluster would add a system to run without being needed. ClickHouse can read the Parquet files directly and write corrections into its own tables in one SQL statement. Spark would be worth it only if raw clicks also fed large analytics or ML jobs.
- **Reconciliation on the serving cluster:** an hourly run reads ~600 MB compressed and the nightly run ~15 GB (~150 GB at 10×). Both run with capped threads and memory (`max_threads`, `max_memory_usage`), and the nightly run is scheduled off-peak, so dashboard queries keep their latency.

### Availability (redirect 99.99%, query 99.9%)
- **Kafka is assumed highly available:** multi-AZ, 3 replicas per message, and a write must reach 2 of them (`min.insync.replicas=2`). The design has no fallback for a full Kafka outage. If one happens, redirects still work, and the producer retries each click for up to 5 min. Its 32 MB buffer (`buffer.memory`) would hold ~9 min at ~200 clicks/s per host across ~50 hosts, so the retry budget runs out first. Clicks still unsent after 5 min are dropped and go unbilled (see the fault tolerance table). Undercounting favors advertisers, so this is accepted for a rare event.
- **Postgres is assumed highly available:** managed Multi-AZ (e.g. RDS, 99.95% SLA, above the 99.9% query target). Redirects never touch it, since the target URL is in the token. The Query Service caches ad ownership in memory for 5 min, so a failover (~1–2 min) doesn't fail queries for recently seen ads; in a longer outage, other queries return 503. The cost: an ownership change takes up to 5 min to apply.
- **Click Service:** stateless, multi-AZ behind the load balancer.
- **Query:** ClickHouse keeps 2 replicas per shard. If a ClickHouse query exceeds its p99.9 (the Query Service's timeout) or fails, the Query Service serves the last cached result for that query (Redis keeps results 1 h, though they count as fresh for only 30 s) with `stale: true`. With no cached result, it returns 503.

### Fault tolerance (exactly-once counting)
- **Why dedup in Flink, not ClickHouse:** ClickHouse's ReplacingMergeTree drops duplicate rows only during background merges, while materialized views aggregate rows as soon as they're inserted, so a duplicate click would already be counted. Exact counts would then need `FINAL` or `uniqExact` over raw clicks on every dashboard query, which is slow at billions of rows. Flink drops duplicates before counting, so ClickHouse only stores totals. Reconciliation does dedup raw clicks in ClickHouse, but only once per hour or night, in batch, where that cost is fine.

| Failure | Effect without handling | Handling |
|---|---|---|
| Producer retry after a lost ack | Duplicate event | Idempotent producer, plus Flink dedup by impression_id |
| User clicks twice, or retries after a slow redirect | Duplicate event | Same impression_id, deduped |
| Click Service crash after the Kafka ack, before the 302 | User retries | The retry is deduped |
| Click Service crash while a produce is still being retried (ack slower than Kafka's p99.9) | Those few clicks lost | Accepted: it needs a host crash inside a window of well under a second, on the rare slow ack. |
| Produce still failing after the 5-min retry budget (Kafka unreachable) | Click dropped, unbilled | The send callback logs the event with its impression_id (so it can be backfilled by hand) and increments `click_events_dropped_total`. Page on-call when that metric is above 0 for 1 min, and alert separately when the producer's error rate rises, before the budget runs out. |
| Flink crash | Replays events since the last checkpoint | Kafka offsets, dedup state and window state restore together. Re-emitted windows overwrite the same (ad_id, minute) row; totals are never added twice. |
| ClickHouse write fails | Window result missing | Retry with backoff and jitter. After 5 failures the job restarts from its checkpoint (nothing lost; Kafka keeps the data). Warn when Flink's consumer lag > 2 min (the freshness target) for 5 min; page when > 10 min. |
| Kafka replay (e.g. reprocessing a day) after buckets are final | Stream rows replace reconciled counts | Reconciled rows carry a version above 2^62, so stream rows never win over them. |
| S3 sink task crash | Buffered clicks not yet in S3 | Offsets weren't committed, so it re-reads from Kafka and rewrites the same file names: no loss, no duplicates. Alert when the sink's consumer lag exceeds 15 min, because reconciliation waits for it. |
| Malformed event | Job crash loop | Send it to a DLQ (dead-letter queue) topic and alert. |
| Event later than the 5 min allowed lateness | Missing from provisional counts | Already in S3 through the sink; counted by reconciliation. |

The final backstop for every row in this table is the hourly and nightly recount from S3. If the stream has any bug, the counts still converge to the raw log.

### Correctness (counting rules with no failures)
- **One click per impression:** the impression_id comes from a signed token, so a client can't invent new impressions. The 24 h dedup window matches the token's lifetime. Flink keeps the first click it sees, and reconciliation the lowest Kafka offset; with impression_id as the partition key these are the same click, so the two differ only when there is a bug.
- **Event time comes from the server:** `received_at` is when the Click Service received the click, not the client's clock, so client clock skew or tampering can't move a click into another bucket. Click Service clocks are NTP-synced, and millisecond skew doesn't matter at 1-minute granularity.
- **Buckets are stored in UTC:** timezones are applied at query time. Day buckets for non-UTC timezones are built from hourly (or minute) rows, never from UTC days.
- **Expired or badly signed tokens:** expired ones are still redirected but not counted; badly signed ones get 400. Both go to a separate topic so fraud analysis can use them later.
- **URL changes:** a new target URL applies to impressions served after the change. Older tokens (up to 24 h) still go to the URL the user was shown.
