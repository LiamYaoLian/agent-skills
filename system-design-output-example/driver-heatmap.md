# Driver Location Heatmap Design Doc

## 1. Functional Requirements
- **FR1** Drivers **publish location updates** while they are **online and eligible** to appear on the supply map.
- **FR2** The platform **aggregates** accepted updates into small map cells, per **1 minute**, for the most recent **20 minutes**.
- **FR3** Map and dashboard clients **read** the recent heatmap for a city or viewport, and **subscribe** to live refresh.
- **FR4** The platform **queries older windows** for analysis, if the window ends **at least 1 hour ago**.
- **FR5** Users request **asynchronous downloads** of historical aggregates over large time ranges.
- **Assumptions:**
  - A **cell** is a ~0.7 km² hexagon from H3, a public grid that nests small hexagons in larger ones. A **tile** is the ~250 km² hexagon around 343 cells.
  - A city is a fixed list of tiles, maintained by the operations team.
  - Data between 20 and 60 minutes old is served by neither FR3 nor FR4.
- **Out of scope:** dispatch, demand heatmaps and surge pricing, tracking one driver, deciding who is eligible (the Driver State Service, another team's), own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Location updates: CP.** Without Kafka's ack the update fails; acceptable, since the next one comes 4 s later. **Creating an export: CP.** If Postgres is unreachable it fails, and the user retries; it isn't urgent. **Eligibility, live map and history: AP**, eventual. |
| **Performance** | A finished minute reaches subscribers within **15 s** (p99). Live read p99 **< 200 ms**. Publish p99 **< 100 ms**. History p95 **< 2 s** per page. 95% of exports done within **30 min**. |

**Picked**
| Requirement | Target |
|---|---|
| **Availability** | Live map and publishing **99.9%**; the map goes **stale rather than blank** when the pipeline stops. |
| **Fault tolerance** | **No driver counted twice or lost** after a crash or retry. |
| **Security** | **No one can follow a driver**: raw locations kept only 24 h, no driver IDs in the counts. |

**Not prioritized:** correctness (decisions 1 and 3), durability (replicated Kafka and ClickHouse are enough), audit (nothing here needs a trail), fairness (a per-user export limit is enough), low cost (the counts are under 1 GB/day).

## 3. Key Decisions

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | A driver sends ~15 updates a minute and may cross several cells. | Count each driver **once per minute, in their last cell**. | Counting updates: ~15× too high. Counting a driver in every cell they touched: the map shows more drivers than exist. | A cell a driver only passed through doesn't show them |
| 2 | 200k viewers look at different viewports, and all need each new minute within 15 s. | Precompute **one frame per tile per minute** (the driver count of each non-empty cell). **Every Live Service node holds all frames** of the last 20 minutes in memory. | Counting raw updates on read: ~300M rows per 20 minutes. One result per viewport: 200k to build every minute (section 9 also compares cells and cities). Redis for the last 20 minutes: it's only ~100 MB, and every node must receive each frame anyway to push it, so Redis would be one more copy to run. | Viewers also get cells just outside their view; a restarted node must reload before it takes traffic |
| 3 | Updates arrive late, so when is a minute finished? | Use the **server's receive time** and close the minute **5 s after it ends**. Later updates are dropped. | Device time: wrong clocks and updates buffered offline would keep minutes open. | A few late updates are lost |
| 4 | After a crash, the same minute is counted and sent again, perhaps slightly differently. | A frame holds the tile's **full counts** and **replaces** any earlier copy, in memory and in storage. | Sending +1/−1 changes: a resend counts twice. Kafka transactions: readers wait up to 30 s for a commit, over the 15 s target. | The live map may briefly show a frame that is then corrected |
| 5 | Supply history is useful for a year or more, but raw locations are personal data. | **Drop the driver ID when counting**, and keep only the counts long term. | Raw updates in S3, counted again by Spark: a year of every driver's movements in one place (~1.7 TB/day), and a second set of counting rules that could disagree with Flink's. | History can't be recounted after 24 h, or ever split into smaller cells |

## 4. Constraints
Assumed numbers for one region, with expected growth already included.

- **Traffic:**
  - 1M drivers online at peak (400k average), one update every 4 s: **250k updates/s** peak, 100k/s average.
  - **200k live viewers** connected at peak; 5k live reads/s.
  - 50 history queries/s; 1,000 exports/day.
- **Data:**
  - An update is ~200 B. **~300k non-empty cells** per minute at peak (120k average), ~5k of them in the largest city.
  - 1-minute counts are kept 13 months, so a month can be compared with the same month last year.

## 5. API
`area` means `city_id=sf` or `bbox=min_lng,min_lat,max_lng,max_lat`. `frame` means `{tile, minute, cells: [{cell, drivers}]}`.

**Publish (FR1)**
- `POST /drivers/me/locations {latitude, longitude, accuracy_meters, device_time} -> 202`. 403 if the driver isn't eligible. The app **never retries**: its next update replaces this one.

**Live map (FR3)**
- `GET /heatmap/live?area -> {frames}`: the last 20 minutes, at most 60 tiles.
- `WS /heatmap/live/stream?area -> frame`: the last 20 minutes, then each new frame. A frame **replaces** an earlier one for the same tile and minute.

**History (FR4)**
- `GET /heatmap/history?area&from&to&granularity=1m|1h&cursor -> {buckets: [{bucket_start, cells: [{cell, drivers // 1h: average per minute}]}], next_cursor}`. 400 if `to` is less than 1 hour ago.

**Export (FR5)**
- `POST /heatmap/exports {city_ids, from, to, granularity} -> 202 {export_id}`
- `GET /heatmap/exports/{export_id} -> {status, download_urls // one Parquet file per day of data}`

<details>
<summary>Size caps, paging, export limits, access</summary>

- **Area cap:** 60 tiles is ~15,000 km², **a whole metro area**. A larger area gets **400**.
- **Changing the viewport:** the client sends a new `area` **on the open WebSocket**, and gets the last 20 minutes only for tiles it didn't have.
- **Paging history:** **a cursor** (the next `bucket_start`), up to 100k cell counts per page, so each page seeks to its start time instead of skipping rows.
- **Export limits:** **400** above 10B cell counts (a year of ~4 cities as large as the largest); **429** above 3 unfinished jobs per user, which also bounds accidental repeats.
- **Access:** the gateway passes the caller's role: driver for FR1, viewer for FR3, **analyst for FR4–FR5**. Only the requester can read an export; its links last 1 hour, and each status call returns new ones.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `driver_status` (external, from the Driver State Service) | driver_id (key), eligible (online and allowed on the map). Compacted (keeps the latest message per key) |
| Kafka `driver_locations` | driver_id (partition key), cell, received_at (server time). Kept 24 h |
| Kafka `heatmap_frames` | tile (partition key), minute, cells [{cell, drivers}]. Kept 7 days |
| ClickHouse `heatmap_1m` | tile + minute (sort key), cells [{cell, drivers}], kafka_offset. ReplacingMergeTree (of rows with the same key, the highest `kafka_offset` wins). Kept 13 months |
| Postgres `city_tiles` | city_id + tile (PK) |
| Postgres `export_jobs` | export_id (PK), requested_by (index), city_ids, from, to, granularity, status, lease_until, attempts, created_at |
| S3 `exports/{export_id}/{day}.parquet` | bucket_start, cell, drivers. Deleted after 7 days |

## 7. High-Level Architecture
```mermaid
flowchart TB
  C["<b>Client</b><br/>driver app, map, dashboard"]
  GW["<b>API Gateway & LB</b><br/>auth, routing, load balancing"]
  DS["<b>Driver State Service</b><br/>external, driver eligibility"]
  IS["<b>Ingest Service</b><br/>checks and publishes updates"]
  KL[("<b>Kafka driver_locations</b><br/>raw updates")]
  F["<b>Flink</b><br/>counts drivers per cell"]
  KF[("<b>Kafka heatmap_frames</b><br/>counts per tile")]
  LS["<b>Live Service</b><br/>last 20 minutes, push"]
  HS["<b>History Service</b><br/>older windows, exports"]
  CH[("<b>ClickHouse</b><br/>13 months of counts")]
  PG[("<b>Postgres</b><br/>export jobs, city tiles")]
  S3[("<b>S3</b><br/>export files")]

  C <--> GW
  GW --> IS
  GW <--> LS
  GW --> HS
  DS -->|driver_status| IS
  IS --> KL --> F --> KF
  KF --> LS
  KF --> CH
  HS --> CH
  HS --> PG
  CH -->|export files| S3
  C -->|download| S3

  classDef client fill:#dbeafe,stroke:#2563eb,color:#111
  classDef service fill:#dcfce7,stroke:#16a34a,color:#111
  classDef store fill:#fef3c7,stroke:#d97706,color:#111
  classDef external fill:#e5e7eb,stroke:#6b7280,color:#111
  class C client
  class GW,IS,F,LS,HS service
  class KL,KF,CH,PG,S3 store
  class DS external
```
Blue: client. Green: our services. Yellow: queues and stores. Gray: external. Export files are downloaded straight from S3 with presigned links (temporary signed URLs), so large files skip the gateway.

## 8. How Each Functional Requirement Works

**FR1 Publish** (`POST /drivers/me/locations`)
1. The **Ingest Service checks eligibility** in an in-memory copy of `driver_status`, which it keeps current from Kafka.
2. It **computes the cell**, stamps its own receive time (decision 3), **publishes** to **Kafka** `driver_locations`, partitioned by `driver_id`, and returns 202 after Kafka's ack.

<details>
<summary>Edge cases: bad GPS, offline buffering, slow Kafka</summary>

- **Bad GPS:** an update with accuracy worse than 100 m gets **400** and isn't counted.
- **Buffered while offline:** an update whose `device_time` is over 30 s old also gets **400**, since it isn't current supply.
- **Slow Kafka:** the Ingest Service gives up after 2 s and returns **503**.

</details>

**FR2 Aggregate** (decisions 1–5)
1. **Flink groups updates by driver** and **keeps the last cell** in each minute.
2. 5 s after the minute ends, **Flink regroups by tile** without the driver ID, **counts drivers per cell**, and **publishes** one frame per tile to **Kafka** `heatmap_frames`.
3. Every **Live Service** node **reads all frames** and **keeps the last 20 minutes** in memory.
4. **ClickHouse**, a separate consumer, **saves** each frame as one row in `heatmap_1m`, in batches every few seconds.

<details>
<summary>Edge case: a tile empties</summary>

- **Last driver leaves a tile:** Flink would have nothing to count, so a timer publishes **one empty frame**, and viewers clear the tile.

</details>

**FR3 Live map** (`GET /heatmap/live`, `WS /heatmap/live/stream`; decision 2)
1. Any **Live Service** node **maps the city or viewport to tiles** and **returns their frames** from memory.
2. For a subscription, the node also **registers the WebSocket** under those tiles.
3. When a new frame arrives, the **Live Service encodes it once** and **pushes the same bytes** to every connection on that tile, spread over up to 5 s.

<details>
<summary>Edge cases: reconnects, node restarts, stalled pipeline</summary>

- **Reconnect:** the client connects to **any node** and gets the last 20 minutes again.
- **Node restart:** it rereads Kafka from 20 minutes before **the newest frame**, not before now, which would find nothing if the pipeline has stalled. It takes traffic **only once it has caught up**, within seconds.
- **Pipeline stalled:** nodes keep the 20 minutes **up to the newest frame**, not up to now, so the map doesn't drain. Clients show **"stale"** when the newest minute is over 3 min old.

</details>

**FR4 History** (`GET /heatmap/history`)
1. The **History Service rejects** a `to` less than 1 hour ago and **maps the area to tiles**.
2. It **queries ClickHouse** `heatmap_1m` with one range scan per tile, using `FINAL` to read only the newest copy of each frame, and **averages by hour** if asked (the hour's sum ÷ 60).

**FR5 Export** (`POST /heatmap/exports`, then poll)
1. The **History Service** applies FR4's time check, **inserts a job** in **Postgres** `export_jobs`, and returns its ID.
2. A background worker in the **History Service claims the oldest job** with a 5-minute lease, which it renews while it works.
3. For each day, the worker has **ClickHouse run FR4's query** and **write one file** straight to **S3**.
4. The worker **marks the job done**, and the next status call returns **presigned S3 links**.

## 9. Deep Dive

### Component tech choices
Section 3 covers the frames, the in-memory Live Service and how resends are handled. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: HTTP, Kafka, Flink, WebSocket, ClickHouse, Postgres</summary>

- **Publishing: HTTP POST**, not WebSocket. Updates are one-way and only every 4 s, so **any Ingest node can take any update**, with no connections to move on a deploy. If the driver app already keeps a connection open (e.g. for dispatch), send updates over that instead.
- **Eligibility: a local copy**, not a call per update, which would put **250k calls/s** on another team's service.
- **Both streams: Kafka**, not direct calls or Redis pub/sub. Flink can **replay a minute** after a crash, and the Live Service and ClickHouse **each read frames at their own pace**.
- **Counting: Flink**, not a job that counts positions in Redis every minute. Flink already **regroups from driver to tile, closes minutes and recovers its state**; the job would need all three built.
- **Push: WebSocket**, not SSE. The client **changes its viewport on the same connection**, and frames are **binary**, which SSE can't carry without ~33% overhead.
- **History: ClickHouse**, not Postgres or Parquet files in S3. A large export reads **billions of counts**, too slow in Postgres. Querying S3 files directly makes **2 s per page** hard to meet. ClickHouse also **writes Parquet to S3 itself**, so exports need no Spark job.
- **Export queue: Postgres**, not SQS. Job status **needs a table anyway**.

</details>

### Why tiles (decision 2)
Cells are too small to send one by one, and viewports are all different. A tile is a fixed unit in between, so one frame serves everyone looking at that area.

| One frame per | Frames per viewer per minute | Result |
|---|---|---|
| Cell | **~5k** for the largest city | Too many messages and subscriptions |
| Viewport | 1 | Almost nothing is shared between viewers |
| City | 1 | A viewer of a few streets gets the whole city |
| **Tile** (chosen) | ~15–20 for the largest city | **Shared by its viewers**; moving the map sends only the new tiles |

### Availability: stale rather than blank
The main risk is **Flink, the one component every frame passes through**.
- **The map goes stale, not blank,** when Flink stops: Live Service nodes serve what they hold. Flink restarts from its last checkpoint (a saved copy of its state and Kafka position, every 30 s) in ~1 min. **Page when the newest frame is over 2 min old.**
- **Any Live Service node can take any viewer,** so losing one only causes reconnects.
- **The live map doesn't query ClickHouse or Postgres,** so if they fail, only history and exports stop. Nodes load `city_tiles` into memory.
- **The last known eligibility is used** while the Driver State Service is down. Drivers who come online meanwhile don't appear until it's back.
- **Assumed:** multi-AZ Kafka stays up. If it doesn't, publishing fails and the map goes stale.

### Fault tolerance: no driver counted twice or lost
The main risk is **Flink redoing a minute after a crash**. Decision 4 settles it: the redone frame replaces the first one everywhere, and a frame that ClickHouse loads twice collapses into one. Accepted gap: if a late update changes the redo so that a tile has no drivers at all, its first frame can stay for that minute. What remains:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **ClickHouse falls behind,** so missing minutes would look like no drivers. | The 1-hour rule leaves **an hour to catch up**, and frames wait in Kafka for 7 days. **Page at 15 min behind.** If `to` is past the newest minute loaded, history and exports return **503**. Accepted gap: while ClickHouse catches up from over an hour behind, some tiles may be missing for a few minutes. | A job that marks each minute as fully loaded: one more job and table, only for outages over an hour. |
| **An export worker dies.** | Its **lease expires**, and another worker redoes the job, overwriting the same files. After 3 attempts the job fails and alerts. | Resuming halfway: most jobs take minutes. |
| **Too many updates are late** (decision 3). | The Ingest Service gives up on Kafka after 2 s, **inside the 5 s allowance**, so they're rare. **Warn above 0.1%** for 5 min. | A longer allowance: every minute would reach the map later. |

### Security: no one can follow a driver
The main risk is **the raw location stream**, the only place that ties a driver to a position.
- **Only the Ingest Service and Flink can read it,** and it expires after 24 h (decision 5).
- **The live map hides cells with 1–2 drivers.** Otherwise a lone driver in a quiet area could be followed from minute to minute. The Live Service drops these cells before encoding a frame, so the quietest areas look empty.
- **History keeps the small counts,** since dropping them would understate supply. Only analysts can read it, at least an hour later.

### Performance
Naive: store every update, and count by cell on each read. Decision 2 replaces that for the live map. The same 1-minute frames also serve history, where **sorting by tile, then minute** lets a page read only its own rows: at most ~6M counts, even for hourly averages. **Exports run on ClickHouse's second replica,** so they don't slow queries.

### Scalability
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Push burst every minute:** 200k viewers × up to 20 KB (the largest city's 5k cells × 4 B). | ~10 Live Service nodes with 20k connections each. **Encoding once** saves CPU, and **sending over 5 s** keeps a node under 1 Gbps. | Compressing per connection: repeats the same work 20k times per node. |
| **Reconnects after a node dies:** 20k viewers × up to 400 KB for 20 minutes. | Clients wait **a random 0–30 s**, which adds at most ~250 Mbps per remaining node. | Sending only missed minutes: more protocol for a rare event. |
| **Every Live Service node holds everything:** 300k cells × 20 minutes. | ~100 MB, and it **grows with cells, not drivers or viewers**. | Splitting tiles across nodes: one viewport would need several nodes. |
| **A crowded tile:** 50k drivers. | Updates are **spread by driver** first, so the tile's Flink task gets only **one record per driver per minute**, under a second of work. | Grouping by tile from the start: one task would take 12.5k updates/s and track every driver there. |

The gateway and the Ingest Service scale out with updates. The rest is small: Kafka takes ~50 MB/s, and 13 months of counts is ~300 GB (120k cells × 4 B per minute).

**Larger scope:** for more regions, run a copy of the whole system in each and send every city to its nearest one. No flow needs data from two regions.
