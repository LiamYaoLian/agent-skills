# Ad Click Aggregator Design Doc

## 1. Functional Requirements
- **FR1** A user **clicks an ad** and is **redirected** to the advertiser's website.
- **FR2** Advertisers **query click metrics** for their ads over a time range, by **minute, hour or day**.
- **Rule** Each impression (one showing of an ad to one user) counts **at most one click**.
- **Out of scope:** own user/auth, ad targeting, ad serving, cross-device tracking, offline channels, advanced click-fraud detection.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Redirect (FR1): AP.** The user is redirected even if Kafka can't store the click. **Metrics (FR2): AP, eventual.** Recent counts are *provisional* until a daily recount makes them *final*; billing reads only final counts. |
| **Performance** | Redirect p99 **< 100 ms** (server side). A click shows in metrics within **2 min** (p99). Query p95 **< 1 s**. Final counts by **02:00 UTC** the next day. |

**Picked**
| Requirement | Target |
|---|---|
| **Durability** | **No redirected click lost**, even when Kafka is down: < 0.1% never reach the raw log. |
| **Correctness** | **No click counted twice**, despite crashes and retries. **Final counts match the raw log exactly**; provisional counts are within 0.1%. |
| **Availability** | Redirect **99.95%**, metrics query **99.9%**. |

**Not prioritized:** audit (the raw log already settles billing disputes), security (standard: signed click tokens, advertisers see only their own ads), fairness (per-advertiser rate limits are enough), low cost (the largest store, the raw log, is only ~55 TB/year in S3).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | The same click can arrive twice: double clicks, user retries, producer retries. | **Dedup in the stream by a signed `impression_id`**, keeping the first click for 24 h. | Redis `SETNX` before writing to Kafka: the two can't be one step, so a crash between them loses or doubles a click. Dedup at query time: every query would scan raw clicks. By IP and ad: many users share one IP. | ~100 GB of stream state; 1–2 min to recover it after a crash |
| 2 | Billing needs exact counts, but a stream can have bugs and miss very late clicks. | **Recount each day from the raw log** with separate code, and **replace the stream's counts**. | Trust the stream alone: a bug stays in the bill. Recount hourly: each run must reread 24 h of IDs to dedup, ~24× the ID reads. | Counting logic written twice; counts are final only the next day |
| 3 | After a crash, the stream replays clicks and writes the same minute again. | Write each minute's **full total as an upsert**, never an increment. | Increments: a replay counts twice. A two-phase-commit sink: results wait for the next checkpoint, which delays metrics. | Hourly and daily tables can't be summed from inserts as they arrive, so the daily recount builds them |
| 4 | One ad can draw **50k clicks/s**. | **Partition by impression, not by ad**, then count in **two stages**: by `(ad_id, hash(impression_id) % 16)`, then by `ad_id`. | Partition by ad: one partition and one worker take the whole flood. Split only hot ads: needs an always-current hot-ad list and misses sudden spikes. | An extra counting stage; the Kafka partition count must be fixed up front |
| 5 | Kafka can be slow or down when a user clicks, and advertisers shouldn't pay for a click that got no redirect. | **Redirect even if Kafka hasn't stored the click**: wait at most **50 ms** for its ack. Without one, **log the click so it can be replayed**, and retry in the background. | Show an error page if there is no ack: Kafka may have stored the click anyway, so it is billed with no redirect. A second event after the redirect, counting only that one: twice the events. | A crash can still lose a few redirected clicks: we undercharge rather than overcharge. A long outage needs a manual replay |
| 6 | Queries over months or years must return in < 1 s. | **Pre-aggregated minute, hour and day tables in UTC**, with timezones applied at query time. | Aggregate raw clicks per query: ~2B rows per day of range. Tables per timezone: one copy for each timezone in use. | Timezones at a 30- or 45-minute offset get hours and days only for the last 90 days |

## 4. Constraints
Assumed numbers, with expected growth already included.

- **Traffic:**
  - Clicks (writes): **100k/s peak**, ~23k/s average (2B/day). The hottest ad alone: up to **50k/s**.
  - Dashboard queries (reads): 10k/s peak, ~2k/s average.
- **Data:**
  - 10M active ads.
  - Raw click event: ~300 B (IDs, timestamp, IP, user agent).
  - Retention: minute metrics **90 days**; hourly and daily metrics and raw clicks for **years**.

## 5. API
- **FR1** `GET /click-redirect?token=<signed {impression_id, ad_id, target_url, issued_at}> -> 302 Location: target_url`
  - **Redirects even if Kafka is down** (decision 5). A **repeat click carries the same token**, so it can't count twice (decision 1).
- **FR2** `GET /ads/{ad_id}/metrics?from&to&granularity=1m|1h|1d&timezone=America/New_York&cursor -> {buckets:[{bucket_start, clicks, final // recounted from the raw log}], next_cursor, stale // from cache because ClickHouse failed}`

<details>
<summary>Token errors, paging, query limits</summary>

- **Expired token** (over 24 h old): **redirected, not counted**.
- **Bad signature:** **400**, since its URL can't be trusted.
- **Paging:** up to 10k buckets per page. The cursor is the next `bucket_start`, not a page number, so each page **seeks in the sort key** instead of skipping rows.
- **Access:** the gateway passes in the caller's identity; **403** for another advertiser's ad.
- **Range and timezone:** `timezone` defaults to the account's; **400** if the range goes past what is kept for that granularity and timezone.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Postgres `ads` | ad_id (PK), advertiser_id (index), campaign_id, target_url, status |
| Kafka `clicks` | impression_id (partition key), ad_id, received_at (server time, UTC), ip, user_agent |
| Central log `click_pending`, `click_delivered` | `click_pending`: all Kafka `clicks` fields, so it can be replayed. `click_delivered`: impression_id, received_at. Written only when Kafka doesn't ack in time; restricted access and a 7-day TTL, since it holds IPs |
| S3 `raw_clicks` | Kafka fields plus kafka_partition, kafka_offset. Parquet (a columnar format), because the recount reads only a few columns; one folder per hour of `received_at` (`date=2026-12-04/hour=13/`) |
| ClickHouse `ad_clicks_1m` | ad_id + minute_ts (sort key; UTC), clicks, version (time written; for the same key, the highest wins). Partitioned by day, so the recount can swap a whole day; TTL 90 days |
| ClickHouse `ad_clicks_1h`, `ad_clicks_1d` | ad_id + hour_ts / day_ts (sort key; UTC), clicks |
| ClickHouse `reconciled_days` | day (sort key). Days are recounted in order, so every day up to the latest one here is final |

## 7. High-Level Architecture
```mermaid
flowchart TB
  U([User]) <-->|click / 302 redirect| CS["Click Service<br/>verify, send to Kafka, redirect"]
  CS --> K[("Kafka<br/>clicks, kept 7 days")]
  CS -.->|only if no ack| L[("Central log<br/>undelivered clicks")]
  L -.->|manual replay| K
  K --> F["Flink<br/>dedup, count per minute"]
  K --> KC["Kafka Connect<br/>batch clicks into files"]
  KC --> S3[("S3<br/>raw click log")]
  S3 --> R["Daily reconciliation<br/>recount in ClickHouse SQL"]
  F -->|provisional counts| CH[("ClickHouse<br/>minute, hour, day counts")]
  R -->|final counts| CH
  A([Advertiser]) --> GW["API Gateway<br/>auth, rate limits"]
  GW --> QS["Query Service<br/>check owner, pick table"]
  PG[("Postgres<br/>ad ownership")] <--> QS
  RC[("Redis<br/>recent results")] <--> QS
  QS <--> CH
```

## 8. How Each Functional Requirement Works

**FR1 Click and redirect** (`GET /click-redirect?token=…`)
1. **Verify:** the Click Service checks the token's signature and 24-h expiry. The token carries `target_url`, so there is **no database lookup**.
2. **Send to Kafka:** it writes the click to the `clicks` topic and waits **at most 50 ms** for the ack that it is replicated across zones (~20 ms at p99.9).
3. **Redirect:** it returns `302` to `target_url`, **with or without the ack** (decision 5).
4. **If there was no ack:** it writes the click to the central log (the existing logging system) as `click_pending` and **retries from memory for up to 2 min**. When Kafka acks, it logs `click_delivered`.

<details>
<summary>Edge cases: long Kafka outage, crashes</summary>

- **Pending for over 5 min** (a long outage, or a crash during the retries): the on-call engineer is paged and runs a script that **replays every `click_pending` with no `click_delivered`**. If Kafka already had the click, **dedup drops the copy**.
- **Replay after the day's recount has run:** **rerun that day's reconciliation**, or the click isn't counted.
- **Crash before `click_pending` leaves the instance:** redirected but **not counted**; at most about the last 50 ms of clicks plus unsent log lines.
- **Crash after Kafka stores the click but before the 302:** the one case where a click **counts without a redirect**, limited to a few ms of one instance's clicks. If the user clicks again, it still counts once.

</details>

**Stream counting** (Kafka → provisional counts for FR2)
1. **Dedup:** Flink keeps the **first click per impression for 24 h**, the token's lifetime (decision 1). An impression's clicks share one Kafka partition, so "first" always means the **lowest offset**.
2. **Count:** per minute of `received_at`, it counts by **`(ad_id, hash(impression_id) % 16)`**, so a hot ad is split across 16 keys, then **sums the 16 partial counts by `ad_id`** (decision 4).
3. **Write:** 30 s after a minute ends, its **full total is upserted** by (ad_id, minute) (decision 3). Rows are batched: one INSERT every 5 s or 50k rows.

<details>
<summary>Edge cases: late clicks, replays</summary>

- **Late click:** the 30 s wait is the watermark (the point where Flink assumes a minute's clicks have arrived). The minute stays open 5 more minutes, so a late click makes it **write its new total**. Anything later is **counted only by the daily recount**.
- **Partial count sent again** (10, then 11 after a late click): the second stage **keeps only the latest of each partial count**, so it adds 11, not 21.
- **Flink replays an old day** (e.g. after a bug fix): the sink **skips days in `reconciled_days`**, so final counts are never overwritten.

</details>

**Daily reconciliation** (Kafka → S3 → final counts; decision 2)
1. **Store:** all day, Kafka Connect uploads each partition's clicks to S3 as a file every 5 min or 400k clicks. It **commits its Kafka offset only after the upload**.
2. **Recount:** at 00:30 UTC, once day D is fully in S3, a SQL job recounts it with the **same rule as Flink: lowest offset per impression**. It skips impressions already clicked on D−1.
3. **Compare:** it alerts if the day's total differs from the stream's by **more than 0.1%**, a sign of a stream bug.
4. **Swap:** the recount, built in a staging table, **replaces day D's minute counts in one step**, so no query sees a half-corrected day.
5. **Finalize:** it builds D's hourly and daily rows from the minute rows, then records D in `reconciled_days`, which **marks D final**.

<details>
<summary>Edge cases: rerun after a crash, small files</summary>

- **Crash midway:** rerun from the start. D's hourly and daily rows are **deleted and rebuilt**, and no query reads them until D is recorded.
- **Small files:** the job also rewrites D's files (up to ~20k) as ~128 MB ones and **deletes the small ones only afterward**. While both exist, the dedup ignores the copies.

</details>

**FR2 Query metrics** (`GET /ads/{ad_id}/metrics`)
1. **Authorize:** the Query Service checks that the caller owns the ad (from Postgres, cached in memory for 5 min).
2. **Check the cache:** if Redis has the same query's result from the **last 30 s**, return it.
3. **Pick the table:** minutes come from `ad_clicks_1m`. Hours and days come from `ad_clicks_1h` and `ad_clicks_1d` for **final days, plus summed minutes for the rest** (decision 6).
4. **Read:** **one range scan over that ad's rows**. Buckets in final days get `final: true`, and the result goes into Redis.

<details>
<summary>Edge cases: timezones, ClickHouse down, replaced rows</summary>

- **Non-UTC days:** summed from **hours**, never from UTC days; for 30- or 45-minute offsets, from **minutes**.
- **ClickHouse errors or times out:** Redis keeps results for 1 h, so the last one is returned with **`stale: true`**; **503** if there is none.
- **Replaced rows not yet merged away:** minute rows are read with ClickHouse's `FINAL`, which **returns only the latest version**; on one ad's rows it is cheap.

</details>

## 9. Deep Dive

### Component tech choices
Section 3 settles where dedup happens, the daily recount, how results are written, and the pre-aggregated tables.

<details>
<summary>Kafka, Flink, ClickHouse, S3, Kafka Connect, reconciliation engine, Redis, Postgres</summary>

- **Click queue: Kafka**, not SQS or Kinesis. SQS can't replay, and Flink and the S3 writer must each read every click. Kinesis would need 100+ shards at peak (1,000 records/s each).
- **Stream processor: Flink**, not Kafka Streams, which rebuilds lost state by replaying a changelog topic: slow at ~100 GB.
- **Aggregates: ClickHouse**, not Cassandra or Druid/Pinot. Cassandra has no general group-by for timezone sums. Druid and Pinot fit the queries, but ClickHouse can also run reconciliation.
- **Raw log: S3**, not ClickHouse or Cassandra. Far cheaper than replicated SSDs, and the source of truth must not share ClickHouse's failures.
- **S3 writer: Kafka Connect**, not Flink. The raw log must not depend on the job it checks.
- **Reconciliation engine: ClickHouse reading S3**, not Spark. A run reads well under 1 TB, so Spark would add a system for no gain.
- **Query cache: Redis**, not ClickHouse's own cache, which is gone when ClickHouse is down, exactly when the stale fallback needs it.
- **Ad metadata: Postgres**, not NoSQL. Small and relational.

</details>

### Durability (no redirected click lost)
The biggest risk is a click that never reaches S3: the daily recount repairs any other mistake.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Kafka is down for more than 2 min**, so retries give up. | **Replay from the central log** once Kafka is back. Page when any click is pending for > 5 min. | Local disk on each Click Service instance: lost with the instance, or needs persistent volumes. Automatic replay: one more pipeline to run for a rare outage. |
| **The S3 writer crashes or falls behind.** | It **re-reads from its last committed offset**; the recount drops clicks stored twice. **Page when it is > 15 min behind**: Kafka keeps clicks for 7 days, which is the time left to fix it. | Exactly-once files: extra rules to prevent duplicates the recount already removes. |

Assumed: Kafka, replicated across three zones, doesn't lose data. If it did, clicks not yet in S3 (the last ~5 min) would be gone.

### Correctness (no click counted twice, final counts match the raw log)
The biggest risk is the stream and the recount applying different rules, so counts change when a day becomes final. Decisions 1 and 3 settle duplicate clicks and rewritten minutes; decision 6 covers timezones.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **They keep different clicks** of one impression, so it lands in different minutes. | Both keep the **lowest offset**. | Earliest `received_at`: Flink would have to hold each impression's clicks before counting. |
| **Flink crashes.** | Dedup state and Kafka offsets **restore from the same checkpoint**, so replayed clicks are deduplicated the same way. | Restart from the latest offset with empty state: skips clicks and forgets which impressions were counted. |
| **A ClickHouse write fails.** | Retry with backoff; after 5 failures, **restart from the checkpoint**. Page when Flink is > 10 min behind. | Skip the minute: provisional counts stay wrong until the next day. |
| **Reconciliation fails or runs late.** | The day **stays provisional, so it isn't billed**. Page if it isn't final by 02:00 UTC. | Finalize the stream's counts on time: bills could include a stream bug. |
| **An impression is clicked on two days**, e.g. 23:59 and 00:01. | The recount of day D **also reads D−1's impression IDs**. | Recount each day alone: the 00:01 click would count again. |
| **Which minute a click belongs to.** | **The Click Service's clock**, synced by NTP. | The client's timestamp: a wrong or tampered clock moves clicks to other minutes. |

### Availability (redirect 99.95%, query 99.9%)
- **Queries turn stale before they fail.** They depend on ClickHouse, the biggest risk here: an outage shows recent dashboards up to 1 h old. A query nobody ran in the last hour gets a 503.
- **Redirects don't depend on Kafka** (decision 5) or any database: an outage adds at most 50 ms. Logging is **asynchronous**, and the retry and log **buffers are capped**, so a long outage can't block or crash the service.

### Performance
The redirect needs no optimization: its only wait is Kafka's ack, capped at 50 ms. The other two do:
- **Freshness (2 min): write each minute as soon as it closes**, instead of waiting for Flink's next checkpoint. Decision 3 makes this safe.
- **Query (p95 < 1 s): read pre-aggregated rows** (decision 6), at most ~130k per query (90 days of minutes) instead of billions of raw clicks.

### Scalability (100k clicks/s, 10k queries/s)
The biggest risk, a hot ad, is settled by decision 4: at 50k clicks/s, each of its 16 partial counts takes ~3k/s, and ClickHouse still gets one row per minute. Reads have no hot key, since only an ad's owner queries it. Stateless services scale out, Kafka takes only 30 MB/s (as must the central log, unsampled, while Kafka is down), and minute rows add ~2.5 GB/day.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Adding Kafka partitions later** sends an impression's clicks to two partitions, whose offsets can't be compared, so the stream and the recount may keep different clicks. | **64 partitions from the start**, sized for peak (~0.5 MB/s each). | Start small and add as traffic grows: causes exactly this. |
| **Dedup state** is ~100 GB (2B IDs × ~50 B). | **On local SSD (RocksDB)**, split by `impression_id` across 64 subtasks. | In memory on the JVM heap: long garbage-collection pauses. |
| **ClickHouse inserts:** it handles ~1 large INSERT/s well, but Flink produces **~30k rows/s**. | **4 writers, each batching for 5 s**: ~1 INSERT/s. | ClickHouse's `async_insert`: the server would decide when rows are written, and so freshness. |
| **Query load when Redis is cold or down:** up to 10k queries/s reach ClickHouse. | Read replicas serve normal misses. The Query Service **caps concurrent ClickHouse queries**; the excess gets 503 until the cache refills. | Replicas for the full 10k/s: mostly idle. |
| **Reconciliation shares ClickHouse with dashboards:** each run reads ~180 GB and dedups 2B IDs. | **Capped threads and memory**, with dedup state spilling to disk. It needs ~30 min of the 90 available. | A separate cluster: idle 23 h a day. |
| **Raw log files:** one S3 write per click would cost **~$10,000/day**. | **Batched files**: at most ~900/hour, with ≤ 15 GB of buffers across the writers. | The Click Service writing batches to S3: a crash loses the buffered clicks. |
| **Backlog after a Flink outage.** | **Sized for 3× peak**, so a 10-min outage clears in ~5 min. | Autoscale on lag: rescaling restarts the job just as the backlog builds. |

## Interview Q&A
Deep-dive questions on this design, with key points in bold. Numbers are at the section 4 peak: **100k clicks/s, ~2B clicks/day**.

### 1. How do you decide when consumer lag threatens the 7-day retention, and what do you do first?

- **Measure lag as time** (age of the oldest unconsumed message), not message count. **Time left = retention − lag**: 5 days of lag on 7-day retention leaves 2 days. **Also watch size limits**: `retention.bytes` or a filling broker disk can delete data before 7 days.
- **The consumer that matters most is the S3 sink**, because S3 is the source of truth. If Flink falls behind but the sink keeps up, reconciliation still produces correct final counts. If the sink falls past retention, clicks are gone for good.
- **Alert in tiers:** Flink lag > 10 min pages right away (freshness is already broken), and **S3 sink lag > 15 min** pages too (S3 is the source of truth, and reconciliation waits on it). The retention alert (**time left < 2 days**) is the last line, for a lag nobody fixed.
- **Actions, in order:**
  1. **Fix the cause:** skew, backpressure from a slow sink (ClickHouse), stuck checkpoints.
  2. **Scale consumers up to the partition count** (Flink parallelism, Connect tasks). Flink is **provisioned at 3× peak**, so it normally catches up on its own.
  3. **Raise `retention.ms` temporarily** if broker disk allows: buys time.
- **Partition count is fixed up front (64, sized for peak).** Adding partitions later remaps impression_ids, so one impression's clicks can land in two partitions whose offsets can't be compared.

### 2. How would you implement idempotent click tracking? (Users are logged in.)

- **impression_id = one ad shown to one user once**, carried in an **HMAC-signed token**, so it can't be forged. Two clicks on that impression share the impression_id → duplicate. **Since users are logged in, add user_id to the token** and count a click only if it matches the session's user, so a shared link or a replayed token isn't counted. The session cookie is signed and **verified locally**, so the redirect gains no dependency, and a mismatch is still redirected, just not counted. (If the rule were "one click per user per ad", key by (user_id, ad_id) instead.)
- **Producer:** idempotent, so a retry doesn't write the click twice. The user is redirected **even without Kafka's ack**; the click is then logged and retried, and **replaying it from the log is safe** because of the dedup below.
- **Flink:** `keyBy(impression_id)`, **keep the first click**, state with a **24 h TTL = the token's lifetime** (expired tokens aren't counted). The first click is the **lowest offset**, and reconciliation uses the same rule.
- **Lookup:** RocksDB with its **in-memory block cache**: hot keys from memory, the rest from local SSD. **Microseconds, no network hop.**
- **Sink:** each window writes its **full total, upserted by (ad_id, minute)** → idempotent.
- **Not chosen: Redis `SETNX` at the Click Service.** Marking an impression seen and producing to Kafka **can't be one atomic step**: a crash between them loses or doubles a click. It also puts Redis on the redirect path, and async replication drops recent keys on failover.

### 3. How does Flink state-based dedup behave on recovery or restart, and what's the tradeoff?

- **Flink restores the dedup state and the Kafka offsets from the same checkpoint**, so they are consistent. Clicks after the checkpoint are replayed and **deduplicated again with the same result**, because an impression's clicks arrive in offset order within one partition.
- **The at-least-once gap is outside Flink:** window results already written to ClickHouse after the last checkpoint are **written again on replay**. That would double count with increments. We write the **full total, upserted by (ad_id, minute)**, so a rewrite overwrites the same row with the same value.
- **Not chosen: a two-phase-commit sink.** Exactly-once end to end, but every result waits for the next checkpoint, adding a checkpoint interval to freshness.
- **Real cost = recovery time.** State ≈ **2B IDs × ~50 B ≈ 100 GB**, split across **16 TaskManagers** (64 subtasks, one per Kafka partition, at 4 slots each; ~300k events/s at 3× peak fits 64 cores) → ~6 GB each → **5–20 s to download** at 0.3–1.2 GB/s per machine. With rescheduling and catch-up, **~1–2 min** of stalled provisional counts.
- **Speed it up:** **local recovery** (reuse the copy on local disk), more `state.backend.rocksdb.checkpoint.transfer.thread.num` (it's per subtask; the limit is the NIC), warm standby TaskManagers.
- **Backstop:** daily reconciliation from S3.

### 4. How do you keep advertiser queries fast, especially over long time ranges?

- **Redis result cache (30 s)** absorbs dashboard refreshes. On a miss, query ClickHouse; **read replicas** take the misses of ~10k QPS.
- **Pre-aggregated tables:** `_1m` (kept 90 days), `_1h`, `_1d` (rebuilt by reconciliation). **Pick the coarsest table that fits**, plus `_1m` for days not yet reconciled (today, and yesterday until ~02:00). A year by day is ~365 rows, 3 years by hour ~26k: **rows stay bounded however long the range**. No month table: a year by day is already tiny, and month boundaries depend on timezone.
- **Sort key (ad_id, time)** → one range scan per query, columnar, touching only that ad's rows.
- **Bound the work:** cursor pagination (10k buckets per page), 1-minute granularity only up to 90 days, query timeouts, per-advertiser rate limits.
- **Timezones** are applied at query time: data stays in UTC, and a non-UTC day is summed from hours. **Gap:** 30/45-minute offsets (India, Nepal) can't be built from hours, and `_1m` is kept only 90 days, so their older days need a **`_15m` rollup** in place of `_1h`.
- **Next step:** reconciled data never changes, so **cache it for hours** and recompute only the recent part.

### 5. How do you handle hot partitions when a popular ad gets a flood of clicks?

- **Make the write path skew-proof by design, not by detecting hot ads.**
- **Click Service:** stateless behind a load balancer, so a hot ad doesn't matter.
- **Kafka:** **keyed by impression_id**, so a hot ad spreads evenly over all partitions however hot it gets.
- **Flink dedup:** keyed by impression_id, which is uniform.
- **Flink counting, two stages:** first by **`(ad_id, hash(impression_id) % 16)`**, then summed by ad_id. Even if all 100k clicks/s were one ad, each of the 16 subtasks sees ~6k/s, and the second stage gets **16 partial sums per ad per minute**. **The second stage keeps only each bucket's latest partial sum** and adds those: a bucket re-emits its full count on a late click (10, then 11), and adding every emission would give 21.
- **ClickHouse never sees the skew:** it gets **one row per (ad, minute)**, so a hot ad costs the same as a cold one. Batched every 5 s or 50k rows (~1 INSERT/s). If sharded, **shard by ad_id hash**: shards grow with the number of ads, not clicks.
- **Not chosen: key by ad_id and salt only hot ads detected from traffic.** It needs a hot-ad list that is always current and shared with every writer and reader, and a sudden spike is missed until the list catches up. Salting every ad costs only a few extra partial sums for cold ads.

### 6. How would you evolve the system so advertisers see clicks in near real time (< 5 s)?

- **Today freshness is ~1.5–2 min**, set by three things: windows emit only after the minute ends, the **watermark adds 30 s**, and results are **cached 30 s**. Change those three and keep the rest.
- **Flink: an early-firing trigger** emits each 1-minute window's **running total every second**, only for ads with new clicks (Flink's built-in periodic trigger fires every open window, so this needs a **custom trigger** that fires only when the count changed). The second stage still keeps each bucket's latest partial sum. Still the full total, upserted by key, so writes stay idempotent and replays stay safe. Watermark and 5-min lateness now only decide when a window closes.
- **Sink:** flush **every 1 s** instead of 5 s (~4 INSERTs/s, still big batches).
- **Query: split it.** Closed minutes come from cache as today. **The last few minutes are read from ClickHouse with ≤ 1 s caching**, and the current minute is flagged `partial`.
- **End to end:** Kafka ~10 ms + two counting stages, each firing every ≤ 1 s + flush ≤ 1 s + query ~100 ms → **~3 s p99**, under 5 s.
- **Costs:** several times more rows and merges in ClickHouse, more read load (recent data isn't cached), and a Flink recovery (~1–2 min) misses 5 s, so **the target is p99**.
- **If ClickHouse can't keep up:** a **Redis layer for the last few minutes**, written by Flink every second and merged with ClickHouse history by the Query Service. Pinot or Druid could ingest from Kafka directly, but they'd need a deduplicated topic from Flink and add another system.
