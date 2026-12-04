# Ad Click Aggregator Design Doc

An Ad Click Aggregator collects and aggregates ad clicks so advertisers can track their ads' performance and tune campaigns. Ads are shown on a website or app, like Facebook.

## 1. Functional Requirements
- **FR1** A user clicks an ad and is redirected to the advertiser's website.
- **FR2** Advertisers query click metrics for their ads over a time range, at 1-minute, 1-hour or 1-day granularity.
- **Rule** One click is counted per impression. Repeat clicks on the same ad impression count once.
- **Out of scope:** ad targeting, ad serving, cross-device tracking, offline channels, and advanced click-fraud detection.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target | Why this level; cost of one level stricter |
|---|---|---|
| **Consistency vs. availability** | **Redirect: AP.** It never waits on counting. **Ingestion: AP.** Clicks are accepted even when downstream is down, then counted later. **Metrics: eventually consistent.** Recent minutes are marked *provisional*; counts become *final* after reconciliation. | A failed redirect loses the click and the user. A count that shows up 2 minutes late loses nothing. |
| **Performance** | Redirect p99 < 50 ms (server side). **Freshness:** a click shows in metrics within 2 min (p99). Query p95 < 1 s. | **Redirect:** the user waits on it. It uses p99 because traffic is high (10k/s), so p99 is stable, and a slow or failed redirect risks a billable click. p99 < 10 ms would need redirects served at the edge, with ad metadata replicated there and the Kafka write moved off the request path, which risks losing clicks. **Freshness:** advertisers tune campaigns within minutes, not seconds. ≤ 10 s would need sub-minute windows and more frequent checkpoints, at several times the stream-processing cost. **Query:** user-facing, called once per action, ~1k QPS, so p95. 1 s keeps the advertiser's train of thought. < 200 ms would need more precomputed rollups and all hot data in memory. |
| **Scalability** | 10× peak (100k clicks/s) without a redesign. Minute data kept 90 days, rollups kept for years. | Big events (a Super Bowl ad) spike traffic. 100× would mean pre-provisioned idle capacity. |

**Picked**
| Requirement | Target | Why this level; cost of one level stricter |
|---|---|---|
| **Availability** | Redirect 99.99%; metrics query 99.9% | Every minute the redirect is down, clicks are lost across all ads. 99.999% would need active-active multi-region with traffic shifts in seconds. Advertisers can retry a query, so 99.9% is enough for it. |
| **Fault tolerance** | Every accepted click is counted **exactly once**, despite crashes and retries. | Absolute: clicks are billed, so a lost click or a double count is a billing error. |
| **Correctness** | Final counts match a recount from the raw log exactly. Provisional counts are within 0.1%. | Final: absolute. Provisional: making it exact would mean waiting for reconciliation, which breaks the freshness target. |

**Not prioritized:**
- **Durability:** covered under fault tolerance. Kafka uses RF=3, and the raw log in S3 is the source of truth.
- **Audit:** the raw clicks retained in S3 settle billing disputes. No separate audit trail.
- **Security:** advertisers can only see their own ads, and click tokens are HMAC-signed. Fraud ML is out of scope.
- **Fairness:** per-advertiser rate limits on queries.
- **Low cost:** aggregates are small, and the compressed raw log is about 15 GB/day in S3.

## 3. Constraints
- **Ads:** 10M active ads. **Clicks:** 10k/s peak, about 2k/s on average, so ~200M clicks/day.
- **Raw click event:** ~300 B (IDs, timestamp, IP, user agent). That is ~60 GB/day, or ~15 GB/day compressed in S3.
- **Kafka:** 10× peak is 100k/s × 300 B = 30 MB/s, which is small for Kafka.
- **Minute aggregates:** at most one row per (ad, minute) that had clicks. That is at most 200M rows/day; realistically ~50M × ~50 B ≈ 2.5 GB/day. One ad over 30 days is at most 43,200 minute rows.
- **Dedup state:** 24 h × 200M clicks × ~40 B ≈ 8 GB, spread across the Flink cluster.
- **Query load:** ~1k QPS from dashboards.

## 4. API
| Endpoint | FR | Notes |
|---|---|---|
| `GET /c?t=<token>` | FR1 | The token is signed when the ad is served: `{impression_id, ad_id, issued_at}` plus an HMAC. Returns `302 Location: target_url`. An invalid or expired token is still redirected but not counted. |
| `GET /ads/{ad_id}/metrics?from&to&granularity=1m\|1h\|1d&tz` | FR2 | Advertiser auth, own ads only. Returns `{buckets:[{ts, clicks, final: bool}]}`. Paginated past 10k buckets. 400 if the range is too long for the granularity. |

## 5. Database Schema
- **Postgres** holds ad metadata. It is small and relational, and the Click Service caches it.
- **Kafka** is the durable click buffer, retained 7 days so data can be replayed.
- **S3 (Parquet)** holds the raw click log, the source of truth for reconciliation.
- **ClickHouse** holds the aggregates. Time-range scans and rollups are fast, and upserts are idempotent (ReplacingMergeTree).

| Store / table | Fields | Key |
|---|---|---|
| Postgres `ads` | ad_id, advertiser_id, campaign_id, target_url, status | PK ad_id; index on advertiser_id |
| Kafka `clicks` | impression_id, ad_id, ts (server receive time, UTC), ip, user_agent | partition key: ad_id, or a salted ad_id for hot ads |
| S3 `raw_clicks` | same fields as Kafka | partitioned by dt/hour |
| ClickHouse `ad_clicks_1m` | ad_id, minute_ts, clicks, version | ORDER BY (ad_id, minute_ts); partitioned by day; TTL 90 days |
| ClickHouse `ad_clicks_1h`, `ad_clicks_1d` | ad_id, ts, clicks | rollups built from `_1m`; kept for years |

## 6. High-Level Architecture
```mermaid
flowchart LR
  U[User] --> CS[Click Service]
  CS -->|302| ADV[Advertiser site]
  CS --> K[(Kafka clicks)]
  CS -.->|Kafka down| SP[(Local disk spool)]
  K --> F[Flink<br/>dedup + 1-min windows]
  F --> CH[(ClickHouse<br/>1m / 1h / 1d)]
  K --> S3[(S3 raw log)]
  S3 --> B[Spark reconciliation<br/>hourly + nightly]
  B --> CH
  A[Advertiser] --> QS[Query Service]
  QS --> RC[(Redis cache)]
  QS --> CH
  CS --> PG[(Postgres ads<br/>cached locally)]
```
- **Click Service:** stateless. Verifies the token, logs the click, and redirects.
- **Flink:** dedups by impression_id, then counts clicks in 1-minute event-time windows.
- **Spark:** recomputes counts from S3 and corrects ClickHouse, which turns provisional counts final.
- **Query Service:** checks authorization, picks the rollup table, and caches recent results for 30 s.

## 7. How Each Functional Requirement Works
**FR1 Click and redirect** (`GET /c?t=…`)
1. The Click Service verifies the HMAC and expiry (24 h).
2. It looks up `target_url` from its local cache, falling back to Postgres.
3. It produces `{impression_id, ad_id, ts}` to Kafka (`acks=all`, idempotent producer) and waits for the ack up to Kafka's measured p99.9 (est. ~20 ms). If the wait times out or Kafka is down, it writes the event to the local disk spool and replays it later.
4. It returns `302` to `target_url`, whether or not the click was counted.

**FR2 Query metrics** (`GET /ads/{id}/metrics`)
1. The Query Service checks that the ad belongs to the caller.
2. It picks the table: `1m` for ranges up to 90 days, otherwise `1h` or `1d`. For a timezone offset that isn't a whole hour, day buckets are built from `1h` (or from `1m` for 30/45-minute offsets).
3. It runs `SELECT ts, clicks … WHERE ad_id = ? AND ts BETWEEN …`, a single range scan on the sort key.
4. It returns the buckets, with `final=false` for minutes not yet reconciled.

**Aggregation pipeline** (keeps FR2 fresh)
1. Flink keys by impression_id and drops any impression already seen (keyed state with a 24 h TTL).
2. It keys by ad_id and counts in 1-minute tumbling **event-time** windows. The watermark trails by 30 s, and events up to 5 minutes late are still accepted.
3. Each window emits the **full total** for (ad_id, minute), which is upserted into ClickHouse. Events later than 5 minutes go to S3 and are picked up by reconciliation.
4. Spark recomputes from S3 hourly for recent data and nightly for the full previous day. It overwrites any bucket that differs, marks the bucket final, and alerts if the difference is above 0.1%.

## 8. Deep Dive

### Consistency vs. availability
- **Redirect:** depends only on the token and the local ad cache. Kafka, Flink and ClickHouse can all be down and redirects still work.
- **Two levels of consistency for counts:**
  - **Provisional** counts come from the stream within 2 minutes.
  - **Final** counts come from the batch recount of the raw log.
  - The API exposes the difference (`final` flag), so advertisers and billing know which numbers are settled.
- **Billing reads only final buckets.**

### Performance
- **Redirect budget:** HMAC check in µs, local cache in µs, Kafka ack p99 ~5 ms, capped at Kafka's p99.9 (~20 ms). Even at the cap that is well under 50 ms.
- **Freshness budget:** 60 s window + 30 s watermark + ~10 s flush and insert ≈ 100 s, under the 2-minute target. Windows are written as idempotent upserts as they close, rather than waiting for Flink's exactly-once checkpoint commit, which would add a checkpoint interval.
- **Query:** reads are pre-aggregated, so 30 days at 1-minute granularity is at most 43k rows from one sort-key range. Longer ranges read rollups. Dashboard refreshes hit the Redis cache (30 s).

### Scalability (to 100k clicks/s)
- **Stateless and partitioned:** the Click Service and Query Service scale horizontally. Kafka needs 64+ partitions, and Flink parallelism matches the partition count.
- **Bottleneck 1: hot ad.** One ad at 50k clicks/s lands on one Kafka partition and one Flink subtask. Following that key through every tier:
  - **Kafka:** hot ads (from a hot-ads list or a detected rate) get a salted key, `ad_id#(hash(impression_id) mod N)`, so their clicks spread across N partitions. Dedup stays correct because it is keyed by impression_id, not ad_id.
  - **Flink:** two-phase aggregation. Each salted key is counted per minute, then a second stage sums the counts by ad_id. The second stage sees only N rows per ad per minute.
  - **ClickHouse:** still one row per (ad, minute), so there is no write hotspot.
  - **Query:** the Redis cache absorbs dashboard traffic for a popular ad.
- **Bottleneck 2: catching up after Flink stops.** While Flink is down, Kafka keeps filling. When Flink restarts, it must process the backlog and keep up with new clicks at the same time. Provisioning it at 3× peak throughput clears a 10-minute outage in about 5 minutes. With 7 days of Kafka retention, no outage loses data.
- **Bottleneck 3: state and storage growth.** At 10×, dedup state grows to ~80 GB, which Flink keeps in RocksDB on SSD, sharded by impression_id. Minute rows expire after 90 days, and only the rollups grow without limit.

### Availability (redirect 99.99%, query 99.9%)
- **Redirect is isolated from the pipeline:**
  - **Kafka down:** clicks go to the local disk spool, which holds about 6 hours. The spool is replayed after Kafka recovers, still deduped by impression_id.
  - **Postgres down:** the local cache keeps serving, since target URLs rarely change. A cache miss while Postgres is down returns 503. This is rare, because hot ads are always cached.
- **Deployment:** multi-AZ for both the Click Service and Kafka. Kafka uses RF=3 and `min.insync.replicas=2`.
- **Query:** ClickHouse keeps 2 replicas per shard. If a ClickHouse query exceeds its p99.9 (the Query Service's timeout), the Query Service serves cached results marked stale, rather than failing.

### Fault tolerance (exactly-once counting)
| Failure | Effect without handling | Handling |
|---|---|---|
| Producer retry after a lost ack | Duplicate event | Idempotent producer, plus Flink dedup by impression_id |
| User clicks twice, or retries after a slow redirect | Duplicate event | Same impression_id, deduped |
| Click Service crash after the Kafka ack, before the 302 | User retries | The retry is deduped |
| Host crash with clicks spooled but not yet fsynced | ≤ 10 ms of clicks lost | Group fsync every 10 ms. This only affects clicks that went to the spool (Kafka slower than its p99.9, or down), which is an accepted, documented risk. |
| Flink crash | Replays events since the last checkpoint | Kafka offsets, dedup state and window state restore together. Re-emitted windows overwrite the same (ad_id, minute) row; totals are never added twice. |
| ClickHouse write fails | Window result missing | Retry with backoff and jitter. After 5 failures the job restarts from its checkpoint (nothing lost; Kafka keeps the data). Alert when lag > 5 min. |
| Malformed event | Job crash loop | Send it to a DLQ topic and alert. |
| Event later than the 5 min allowed lateness | Missing from provisional counts | Goes to S3; counted by reconciliation. |

The final backstop for every row in this table is the hourly and nightly recount from S3. If the stream has any bug, the counts still converge to the raw log.

### Correctness (counting rules with no failures)
- **One click per impression:** the impression_id comes from a signed token, so a client can't invent new impressions. The 24 h dedup window matches the token's lifetime.
- **Event time comes from the server:** `ts` is when the Click Service received the click, not the client's clock, so client clock skew or tampering can't move a click into another bucket. Click Service clocks are NTP-synced, and millisecond skew doesn't matter at 1-minute granularity.
- **Buckets are stored in UTC:** timezones are applied at query time. Day buckets for non-UTC timezones are built from hourly (or minute) rows, never from UTC days.
- **Invalid or expired tokens:** the user is still redirected, but the click isn't counted. These events go to a separate topic so fraud analysis can use them later.
