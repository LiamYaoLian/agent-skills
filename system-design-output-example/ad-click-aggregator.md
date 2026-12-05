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
| **Consistency vs. availability** | **Redirect: CP on Kafka.** It waits for Kafka's ack, so a Kafka outage shows an error page; it doesn't need Postgres, Flink or ClickHouse. **Ingestion: AP downstream of Kafka.** Clicks are accepted while Flink or ClickHouse is down and counted later. **Metrics: eventually consistent.** Recent buckets are *provisional* until reconciliation makes them *final*; the API's `final` flag says which, and billing reads only final buckets. |
| **Performance** | Redirect p99 < 100 ms (server side). **Freshness:** a click shows in metrics within 2 min (p99). Query p95 < 1 s. **Final counts:** by 02:00 UTC the next day. |

**Picked**
| Requirement | Target |
|---|---|
| **Fault tolerance** | Every click that got a redirect is counted **exactly once**, despite crashes and retries. |
| **Correctness** | Final counts match a recount from the raw log exactly. Provisional counts are within 0.1%. |
| **Availability** | Redirect 99.95%, the same as Kafka's; metrics query 99.9% |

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
  - Expired token: redirected, not counted. Bad signature: 400, since its URL can't be trusted. No Kafka ack within 1 s: 503, and the retry reuses the token.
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
2. It produces the click to Kafka (`acks=all`, idempotent producer, so retries don't duplicate) and waits up to 1 s for the ack (~20 ms at p99.9; the timeout only matters during a broker failover).
3. On the ack it returns `302` to `target_url`. If the produce fails or times out, it returns 503 with a retry button; the retry reuses the token, so if the first produce succeeded late, Flink drops the copy.

**FR2 Query metrics** (`GET /ads/{id}/metrics`)
1. The Query Service checks that the caller owns the ad (ownership cached in memory for 5 min).
2. If Redis has the same query's result from the last 30 s, it returns that. Otherwise it queries ClickHouse and caches the result for 1 h, for the stale fallback.
3. `granularity` picks the table: `_1m` (up to 90 days); `_1h` or `_1d` for reconciled days, plus sums of `_1m` for the rest. Day buckets for a non-UTC timezone are summed from hours (from minutes for 30/45-minute offsets), never from UTC days.
4. It runs `SELECT minute_ts, clicks FROM ad_clicks_1m FINAL WHERE ad_id = ? AND minute_ts BETWEEN …`, one sort-key range scan. `FINAL` hides rows replaced but not yet merged away; on one ad's rows it is cheap.
5. Buckets in days up to max(day) in `reconciled_days` are marked `final`.

**Aggregation pipeline** (keeps FR2 fresh)
1. Flink keys by impression_id and keeps the first click per impression for 24 h. One impression's clicks share a Kafka partition, so this is the lowest-offset click.
2. It counts in 1-minute event-time windows (by when the click happened), in two stages so a hot ad isn't one hot key (see Scalability). A window first emits 30 s after its minute ends (the watermark, the slowest partition's), so a click shows within ~1.5 min; a partition with no clicks for 1 min is left out (Flink's idleness), so it can't stall every window. After that, the window stays open 5 more minutes, enough for clicks on a partition that stalled during a broker failover: a late click still updates it, and it emits its new total; later ones are counted only by reconciliation.
3. Each window emits its **full total** for (ad_id, minute), upserted into ClickHouse in batches: one INSERT every 5 s or 50k rows. The sink skips days already in `reconciled_days`, so a Kafka replay (after a bug fix or an old checkpoint) can't overwrite final counts.
4. Reconciliation, SQL in ClickHouse over the S3 files (`s3()`), is a second implementation, so a stream bug shows up as a mismatch. At 00:30 UTC it recounts day D, once the S3 sink has caught up past D's end. It keeps the lowest-offset click per impression, skipping impressions seen in the last 24 h of D−1, writes the counts to a staging table, and alerts if the day's total differs from the stream's by more than 0.1%. It then swaps day D's `_1m` partition for the staging table, rebuilds D's `_1h` and `_1d` rows from `_1m` (not materialized views: a view adds every insert, so a window emitted as 100 then 101 would add 201 to the hour), and records D in `reconciled_days`. Last, since it has just read all of D's raw files, it writes them back as ~128 MB Parquet files in the same hour folders (named by part number, so a rerun overwrites them) and only then deletes the small ones.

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
| **Duplicate click** (producer retry, user retry after an error page, double click): counted twice. | Idempotent producer, plus Flink dedup by impression_id for 24 h, the token's lifetime. | Dedup by IP and ad: many users share one IP behind NAT. Kafka transactions alone: they don't stop a user's double click. Redis `SETNX` at the Click Service: marking an impression seen and writing to Kafka can't be one step, so a crash between them loses or doubles a click; it also puts Redis on the redirect path. |
| **Kafka ack slow, or Kafka down:** the click can't be made durable. | No redirect without the ack: after 1 s, return 503 with a retry button that reuses the token. Page on the 503 rate. | Redirect anyway and retry in the background: a crash or a long outage loses the click. Write a local log on ack timeout: redirects would survive a Kafka outage, but each Click Service would need a persistent volume, a forwarder, and draining before scale-in. |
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

### Availability (redirect 99.95%, query 99.9%)
- **Redirects are as available as Kafka.** Kafka runs 3 replicas across AZs with `min.insync.replicas=2` and no unclean leader election. A broker crash shows errors on its partitions for ~10 s until new leaders are elected; a full outage shows errors everywhere. Accepted to keep the Click Service stateless; a local log on ack timeout is the upgrade if redirects must outlast Kafka.
- **Queries degrade to stale, not errors.** If ClickHouse errors or times out (its p99.9), the Query Service returns the last Redis result (kept 1 h) with `stale: true`, or 503 if there is none.

### Performance
- **Redirect (p99 < 100 ms):** no lookup, and Kafka's ack takes ~20 ms at p99.9 (FR1 steps 1–2).
- **Freshness (2 min):** Flink upserts each window as it closes instead of at its checkpoint commit, which would add a checkpoint interval.
- **Query (p95 < 1 s):** pre-aggregated tables, so a query reads at most tens of thousands of rows instead of raw clicks; Redis absorbs repeated dashboard refreshes.

### Scalability (to 100k clicks/s)
Stateless services scale out, Kafka takes only 30 MB/s at 10×, and minute rows (~2.5 GB/day) expire after 90 days. What needs work:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Hot ad:** one ad at 50k clicks/s would overload one Kafka partition and one Flink subtask. | Kafka is keyed by impression_id, spreading its clicks over all partitions. Flink counts by (ad_id, hash(impression_id) mod 16), then sums by ad_id, keeping only each bucket's latest count, since a bucket re-emits its full count on a late click. | Key by ad_id and salt only hot ads: it needs a current hot-ads list, and event-time windows need no per-ad order. |
| **Kafka partition count:** adding partitions later remaps impression_ids, so one impression's clicks can land in two partitions, whose offsets can't be compared. Flink and reconciliation may then count it in different minutes, so final counts move away from provisional ones without a bug. | 64 partitions from the start, sized for 10× (~0.5 MB/s each). | Start small and add partitions as traffic grows: hits the remap above. |
| **Backlog after a Flink outage.** | Flink is provisioned at 3× peak, so a 10-min outage clears in ~5 min. | Autoscale Flink on lag: rescaling restarts the job and takes minutes, adding delay just when the backlog builds. |
| **Dedup state:** ~100 GB at 10× (2B impression_ids × ~50 B). | RocksDB on local SSD, sharded by impression_id. | The JVM heap: ~100 GB of heap means long GC pauses and slow checkpoints. |
| **ClickHouse inserts:** each INSERT creates a part to merge, ClickHouse wants ~1/s, and Flink emits ~30k rows/s at 10×. | 4 sink subtasks each send one INSERT every 5 s: ~1 INSERT/s. | ClickHouse's `async_insert`: the server would decide flush timing, and so freshness. |
| **Raw log writes:** one S3 PUT per click would cost ~$10,000/day and leave millions of tiny files. | Kafka Connect batches clicks into Parquet files (≤ ~900/hour at 10×, sink memory ≤ ~15 GB), compacted daily by reconciliation. | The Click Service writing to S3 directly: S3 latency and errors would land on the redirect path. |
| **Reconciliation load:** per run at 10×, ~180 GB read (a day of clicks plus D−1's impression_ids) and ~150 GB of compacted files written, on the serving cluster. | One run a day, with capped threads and memory so dashboard queries keep their latency. | Reconcile hourly: a stream bug would show up within an hour instead of the next day, but to dedup across hours each run must reread the past 24 h of impression_ids, so a day's runs read ~24× as many IDs. |

## Interview Q&A
Deep-dive questions on this design, with key points in bold. Numbers are at the 10× growth target: **100k clicks/s, ~2B clicks/day**.

### 1. How would you scale the system to handle 100k clicks/s without dropping any?

- **Click Service and Query Service are stateless** → scale out behind a load balancer.
- **Kafka:** 100k × 300 B = **30 MB/s**, small for Kafka. **64 partitions keyed by impression_id, not ad_id**: a hot ad spreads over all partitions, and one impression's clicks stay in one partition, **in offset order**, which dedup needs.
- **No redirect without the Kafka ack:** `acks=all` + **idempotent producer**, wait **up to 1 s** (the ack is ~20 ms at p99.9). If it fails, **return 503 with a retry button that reuses the token**. So **every redirected click is in Kafka**, and the Click Service stays **stateless**. An ack means durable only with **3 replicas across AZs, `min.insync.replicas=2` and no unclean leader election**. Once Kafka acks, nothing downstream can lose it: **7-day retention**, and every consumer resumes from its offset.
- **Dedup state** (~100 GB) lives in **RocksDB on local SSD**, not the JVM heap or Redis.
- **Batch every write:** ClickHouse gets **one INSERT every 5 s or 50k rows** (each INSERT creates a part to merge; it wants ~1/s). S3 gets Parquet files from Kafka Connect (one PUT per click would cost **~$10,000/day**: 2B PUTs × $0.005 per 1,000).
- **Backstop:** every click is in the **raw log in S3**, and **daily reconciliation recounts it**.
- **Edge cases:** the first produce may succeed late and the retry writes the click again → **same impression_id, so Flink dedups**. A Click Service crash before the ack → the user got no redirect and clicks again; nothing was accepted, so nothing is lost. **Use non-blocking I/O**: a 1-s Kafka stall at 100k/s means ~100k requests waiting, too many for a thread each.
- **The cost: redirects are only as available as Kafka.** A broker crash shows errors on its partitions for ~10 s; a Kafka outage shows them everywhere.
- **Not chosen:** redirect anyway and retry in the background (a crash or long outage loses the click). **Upgrade if redirects must outlast Kafka:** on ack timeout, append the click to a local log on a persistent volume and fsync before redirecting, with a forwarder to Kafka; then errors need Kafka and the disk to fail together.

### 2. How do you decide when consumer lag threatens the 7-day retention, and what do you do first?

- **Measure lag as time** (age of the oldest unconsumed message), not message count. **Time left = retention − lag**: 5 days of lag on 7-day retention leaves 2 days. **Also watch size limits**: `retention.bytes` or a filling broker disk can delete data before 7 days.
- **The consumer that matters most is the S3 sink**, because S3 is the source of truth. If Flink falls behind but the sink keeps up, reconciliation still produces correct final counts. If the sink falls past retention, clicks are gone for good.
- **Alert in tiers:** Flink lag > 10 min pages right away (freshness is already broken), and **S3 sink lag > 15 min** alerts (reconciliation waits on it). The retention alert (**time left < 2 days**) is the last line, for a lag nobody fixed.
- **Actions, in order:**
  1. **Fix the cause:** skew, backpressure from a slow sink (ClickHouse), stuck checkpoints.
  2. **Scale consumers up to the partition count** (Flink parallelism, Connect tasks). Flink is **provisioned at 3× peak**, so it normally catches up on its own.
  3. **Raise `retention.ms` temporarily** if broker disk allows: buys time.
- **Partition count is fixed up front (64, sized for 10×).** Adding partitions later remaps impression_ids, so one impression's clicks can land in two partitions whose offsets can't be compared.

### 3. How would you implement idempotent click tracking? (Users are logged in.)

- **impression_id = one ad shown to one user once**, carried in an **HMAC-signed token**, so it can't be forged. Two clicks on that impression share the impression_id → duplicate. **Since users are logged in, add user_id to the token** and count a click only if it matches the session's user, so a shared link or a replayed token isn't counted. The session cookie is signed and **verified locally**, so the redirect gains no dependency, and a mismatch is still redirected, just not counted. (If the rule were "one click per user per ad", key by (user_id, ad_id) instead.)
- **Producer:** idempotent, so a retry doesn't write the click twice.
- **Flink:** `keyBy(impression_id)`, **keep the first click**, state with a **24 h TTL = the token's lifetime** (expired tokens aren't counted). The first click is the **lowest offset**, and reconciliation uses the same rule.
- **Lookup:** RocksDB with its **in-memory block cache**: hot keys from memory, the rest from local SSD. **Microseconds, no network hop.**
- **Sink:** each window writes its **full total, upserted by (ad_id, minute)** → idempotent.
- **Not chosen: Redis `SETNX` at the Click Service.** Marking an impression seen and producing to Kafka **can't be one atomic step**: a crash between them loses or doubles a click. It also puts Redis on the redirect path, and async replication drops recent keys on failover.

### 4. How does Flink state-based dedup behave on recovery or restart, and what's the tradeoff?

- **Flink restores the dedup state and the Kafka offsets from the same checkpoint**, so they are consistent. Clicks after the checkpoint are replayed and **deduplicated again with the same result**, because an impression's clicks arrive in offset order within one partition.
- **The at-least-once gap is outside Flink:** window results already written to ClickHouse after the last checkpoint are **written again on replay**. That would double count with increments. We write the **full total, upserted by (ad_id, minute)**, so a rewrite overwrites the same row with the same value.
- **Not chosen: a two-phase-commit sink.** Exactly-once end to end, but every result waits for the next checkpoint, adding a checkpoint interval to freshness.
- **Real cost = recovery time.** State ≈ **2B IDs × ~50 B ≈ 100 GB**, split across e.g. 16 TaskManagers → ~6 GB each → **5–20 s to download** at 0.3–1.2 GB/s per machine. With rescheduling and catch-up, **~1–2 min** of stalled provisional counts.
- **Speed it up:** **local recovery** (reuse the copy on local disk), more `state.backend.rocksdb.checkpoint.transfer.thread.num` (it's per subtask; the limit is the NIC), warm standby TaskManagers.
- **Backstop:** daily reconciliation from S3.

### 5. How do you keep advertiser queries fast, especially over long time ranges?

- **Redis result cache (30 s)** absorbs dashboard refreshes. On a miss, query ClickHouse; **read replicas** take the misses of ~10k QPS at 10×.
- **Pre-aggregated tables:** `_1m` (kept 90 days), `_1h`, `_1d` (rebuilt by reconciliation). **Pick the coarsest table that fits**, plus `_1m` for days not yet reconciled (today, and yesterday until ~02:00). A year by day is ~365 rows, 3 years by hour ~26k: **rows stay bounded however long the range**. No month table: a year by day is already tiny, and month boundaries depend on timezone.
- **Sort key (ad_id, time)** → one range scan per query, columnar, touching only that ad's rows.
- **Bound the work:** cursor pagination (10k buckets per page), 1-minute granularity only up to 90 days, query timeouts, per-advertiser rate limits.
- **Timezones** are applied at query time: data stays in UTC, and a non-UTC day is summed from hours. **Gap:** 30/45-minute offsets (India, Nepal) can't be built from hours, and `_1m` is kept only 90 days, so their older days need a **`_15m` rollup** in place of `_1h`.
- **Next step:** reconciled data never changes, so **cache it for hours** and recompute only the recent part.

### 6. How do you handle hot partitions when a popular ad gets a flood of clicks?

- **Make the write path skew-proof by design, not by detecting hot ads.**
- **Click Service:** stateless behind a load balancer, so a hot ad doesn't matter.
- **Kafka:** **keyed by impression_id**, so a hot ad spreads evenly over all partitions however hot it gets.
- **Flink dedup:** keyed by impression_id, which is uniform.
- **Flink counting, two stages:** first by **(ad_id, hash(impression_id) mod 16)**, then summed by ad_id. Even if all 100k clicks/s were one ad, each of the 16 subtasks sees ~6k/s, and the second stage gets **16 partial sums per ad per minute**. **The second stage keeps only each bucket's latest partial sum** and adds those: a bucket re-emits its full count on a late click (10, then 11), and adding every emission would give 21.
- **ClickHouse never sees the skew:** it gets **one row per (ad, minute)**, so a hot ad costs the same as a cold one. Batched every 5 s or 50k rows (~1 INSERT/s). If sharded, **shard by ad_id hash**: shards grow with the number of ads, not clicks.
- **Not chosen: key by ad_id and salt only hot ads detected from traffic.** It needs a hot-ad list that is always current and shared with every writer and reader, and a sudden spike is missed until the list catches up. Salting every ad costs only a few extra partial sums for cold ads.

### 7. How would you evolve the system so advertisers see clicks in near real time (< 5 s)?

- **Today freshness is ~1.5–2 min**, set by three things: windows emit only after the minute ends, the **watermark adds 30 s**, and results are **cached 30 s**. Change those three and keep the rest.
- **Flink: an early-firing trigger** emits each 1-minute window's **running total every second**, only for ads with new clicks (Flink's built-in periodic trigger fires every open window, so this needs a **custom trigger** that fires only when the count changed). The second stage still keeps each bucket's latest partial sum. Still the full total, upserted by key, so writes stay idempotent and replays stay safe. Watermark and 5-min lateness now only decide when a window closes.
- **Sink:** flush **every 1 s** instead of 5 s (~4 INSERTs/s, still big batches).
- **Query: split it.** Closed minutes come from cache as today. **The last few minutes are read from ClickHouse with ≤ 1 s caching**, and the current minute is flagged `partial`.
- **End to end:** Kafka ~10 ms + two counting stages, each firing every ≤ 1 s + flush ≤ 1 s + query ~100 ms → **~3 s p99**, under 5 s.
- **Costs:** several times more rows and merges in ClickHouse, more read load (recent data isn't cached), and a Flink recovery (~1–2 min) misses 5 s, so **the target is p99**.
- **If ClickHouse can't keep up:** a **Redis layer for the last few minutes**, written by Flink every second and merged with ClickHouse history by the Query Service. Pinot or Druid could ingest from Kafka directly, but they'd need a deduplicated topic from Flink and add another system.
