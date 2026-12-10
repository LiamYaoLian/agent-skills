# Driver Location Heatmap Design Doc

## 1. Functional Requirements
- **FR1** Drivers **publish location updates** while they are **online and eligible** to appear on the supply map.
- **FR2** The platform **aggregates** accepted updates into small map cells, per **1 minute**, for the most recent **20 minutes**.
- **FR3** Map and dashboard clients **read** the recent heatmap for a city or viewport, and **subscribe** to live refresh.
- **FR4** The platform **queries older windows** for analysis, if the window ends **at least 1 hour ago**.
- **FR5** Users request **asynchronous downloads** of historical aggregates over large time ranges.
- **Assumptions:**
  - A **cell** is a ~0.7 km² hexagon from H3, a public map grid. A **tile** is the ~250 km² hexagon around 343 cells.
  - A city is a fixed list of tiles, maintained by the operations team.
  - Data between 20 and 60 minutes old is served by neither FR3 nor FR4.
- **Out of scope:** dispatch, demand heatmaps, surge pricing, tracking one driver, deciding who is eligible (the Driver State Service, another team's), own user/auth.

## 2. Non-Functional Requirements

| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Location updates: CP.** Without Kafka's ack the update fails; the next comes 5 s later. **Creating an export: CP.** Without Postgres it fails, and the user retries. **Eligibility, live map and history: AP**, eventual. |
| **Performance** | An accepted update is on the live map within **3 s** (p95). Live read p95 **< 500 ms**. History p95 **< 5 s** per page. 95% of exports done within **30 min**, without slowing the live map. |
| **Availability** | Live map and publishing **99.9%**; the map goes **stale rather than blank** when the pipeline stops. |
| **Durability** | **No accepted update lost**, and history can be **recounted from raw updates** for as long as it's kept. |
| **Fault tolerance** | **No driver counted twice or lost** in history after duplicates, late updates, crashes or retries. The newest live minute may be approximate. |

**Not prioritized:** correctness (decisions 1 and 5), security (access rules in section 5), audit (not needed), fairness (a per-user export limit is enough), low cost (S3 is cheap).

## 3. Key Decisions

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | A driver sends ~12 updates a minute, sometimes twice, and may cross several cells. | Count each driver **once per minute, in their last cell**. | Counting updates: ~12× too high. Counting every cell they touched: more drivers than exist. | A cell a driver only passed through doesn't show them |
| 2 | An update must show within 3 s, but a minute takes 60 s to finish. | **Show the minute while it fills**: every second, write a **frame** (the driver count of each non-empty cell) for each changed tile. It holds **full counts** and replaces the last one. | Waiting for the minute to end: over 60 s. Writing +1/−1 changes: a resend after a crash counts twice. | The newest minute is too low for its first ~5 s, until every driver has reported |
| 3 | 200k viewers look at different viewports. | Build frames **per tile**, not per viewer. Keep the last 20 minutes in **Redis**, which also **notifies Live Service nodes** of new frames (pub/sub), so any node can serve any viewer. | One result per viewport: up to 200k to build every second. Frames in Kafka and in every node's memory: a restarted node must reread ~1 GB to rebuild ~50 MB. | Viewers also get cells just outside their view; pub/sub can lose a message, so nodes recheck Redis |
| 4 | The live map must be fast, but history must be complete and recountable. | **Count history separately, from raw updates kept in S3.** | Saving live frames as history: it would miss late updates, and a counting bug couldn't be repaired. | Two sets of counting rules, which can differ slightly; 13 months of driver movements to protect |
| 5 | Analysts must never see a half-loaded window, or old and new counts mixed after a recount. | Count in **10-minute slices**, each under a new `run_id`. A slice becomes visible when **`history_slices` points to that run**. | Overwriting rows in place: queries would see a mix. Hourly slices: 10:00–10:05 is needed at 11:05, 5 min after its hour ends. | A window with an uncounted slice gets 503 |
| 6 | Device clocks can be wrong, so which minute does an update belong to? | The minute of the **server's receive time**. | Device time: a wrong clock puts a driver in the wrong minute. | Network delay can move an update into the next minute |

## 4. Constraints
Growth is included. Driver numbers are given; the rest are assumptions.

- **Traffic:**
  - 2M drivers a day; **500k online** at peak (200k average, assumed), one update every 5 s: **100k updates/s** peak, 40k/s average.
  - **200k live viewers** connected at peak; 5k live reads/s.
  - 50 history queries/s; 1,000 exports/day.
- **Data:**
  - An update is ~200 B (~50 B in compressed Parquet). ~150k non-empty cells at peak (60k average), ~5k of them in the largest city.
  - Raw updates and 1-minute counts are kept **13 months**, to compare a month with the same month last year.

## 5. API
`area` means `city_id=sf` or `bbox=min_lng,min_lat,max_lng,max_lat`. `frame` means `{tile, minute, cells: [{cell, drivers}]}`.

**Publish (FR1)**
- `POST /drivers/me/locations {latitude, longitude, accuracy_meters, device_time} -> 202`. 403 if not eligible. The app **never retries**: its next update replaces this one.

**Live map (FR3)**
- `GET /heatmap/live?area -> {newest_minute, updated_at // last write by Flink, frames}`: the last 20 minutes, including the current one, at most 60 tiles.
- `WS /heatmap/live/stream?area -> frame`: the last 20 minutes, then **only the cells that changed**, each with its new count. `newest_minute` and `updated_at` follow every 10 s and when a minute starts.

**History (FR4)**
- `GET /heatmap/history?area&from&to&granularity=1m|1h&cursor -> {buckets: [{bucket_start, cells: [{cell, drivers // 1h: average per minute}]}], next_cursor}`. 400 if `to` is less than 1 hour ago; **503** if a slice isn't counted yet.

**Export (FR5)**
- `POST /heatmap/exports {city_ids, from, to, granularity} -> 202 {export_id}`
- `GET /heatmap/exports/{export_id} -> {status, download_urls // one Parquet file per day of data}`

<details>
<summary>Size caps, paging, export limits, access</summary>

- **Area cap:** 60 tiles is ~15,000 km², **a whole metro area**. Above that, **400**.
- **Changing the viewport:** the client sends a new `area` **on the open WebSocket**, and gets 20 minutes only for new tiles.
- **Paging history:** **a cursor** (the next `bucket_start`), so each page seeks instead of skipping rows; up to 100k cell counts per page.
- **Export limits:** **400** above 10B cell counts; **429** above 3 unfinished jobs per user.
- **Access:** the gateway passes the caller's role: driver (FR1), viewer (FR3) or **analyst (FR4–FR5)**. Only the requester can read an export; links last 1 hour.
- **Privacy:** the live map **leaves out cells with 1–2 drivers**, so no one can follow a lone driver. Only counting jobs read raw updates.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `driver_status` (external, from the Driver State Service) | driver_id (key), eligible (online and allowed on the map). Compacted (keeps the latest message per key) |
| Kafka `driver_locations` | driver_id (partition key), latitude, longitude, cell, received_at (server time). Kept 3 days |
| Redis `live_tile:{tile}` (hash) | minute mod 20 (field, so a new minute overwrites an old one) → {minute, cells [{cell, drivers}]}. No expiry |
| Redis `live_status` | newest_minute, updated_at |
| S3 `raw_locations/{10-minute slice}/` | the fields of `driver_locations`, in Parquet. Kept 13 months |
| ClickHouse `heatmap_1m` | tile + minute (sort key), run_id, cells [{cell, drivers}]. Kept 13 months |
| Postgres `history_slices` | slice_start (PK), run_id (the visible run), lease_until |
| Postgres `export_jobs` | export_id (PK), requested_by (index), city_ids, from, to, granularity, status, lease_until, attempts, created_at |
| Postgres `city_tiles` | city_id + tile (PK) |
| S3 `exports/{export_id}/{day}.parquet` | bucket_start, cell, drivers. Deleted after 7 days |

## 7. High-Level Architecture
```mermaid
flowchart TB
  C["<b>Client</b><br/>driver app, map, dashboard"]
  GW["<b>API Gateway & LB</b><br/>auth, routing, load balancing"]
  DS["<b>Driver State Service</b><br/>external, driver eligibility"]
  IS["<b>Ingest Service</b><br/>checks and publishes updates"]
  KL[("<b>Kafka driver_locations</b><br/>accepted updates")]
  F["<b>Flink</b><br/>live counts per tile"]
  R[("<b>Redis</b><br/>last 20 minutes, notifications")]
  LS["<b>Live Service</b><br/>live reads and push"]
  SK["<b>S3 Sink</b><br/>saves raw updates"]
  S3[("<b>S3</b><br/>raw updates, export files")]
  CH[("<b>ClickHouse</b><br/>counts and serves history")]
  HS["<b>History Service</b><br/>queries, counting, exports"]
  PG[("<b>Postgres</b><br/>slices, export jobs, cities")]

  C <--> GW
  GW --> IS
  GW <--> LS
  GW --> HS
  DS -->|driver_status| IS
  IS --> KL
  KL --> F --> R
  R <--> LS
  KL --> SK --> S3
  HS --> CH
  HS --> PG
  CH <-->|raw in, exports out| S3

  classDef client fill:#dbeafe,stroke:#2563eb,color:#111
  classDef service fill:#dcfce7,stroke:#16a34a,color:#111
  classDef store fill:#fef3c7,stroke:#d97706,color:#111
  classDef external fill:#e5e7eb,stroke:#6b7280,color:#111
  class C client
  class GW,IS,F,LS,SK,HS service
  class KL,R,CH,PG,S3 store
  class DS external
```
Blue: client. Green: our services. Yellow: queues and stores. Gray: external. Not drawn: clients download exports straight from S3 (presigned links), so large files skip the gateway.

## 8. How Each Functional Requirement Works

**FR1 Publish** (`POST /drivers/me/locations`)
1. The **Ingest Service checks eligibility** in an in-memory copy of `driver_status`, kept current from Kafka.
2. It **computes the cell**, stamps its receive time (decision 6), **publishes** to **Kafka** `driver_locations`, partitioned by `driver_id`, and returns 202 after Kafka's ack.
3. The **S3 Sink** (Kafka Connect), a separate consumer from Flink, **saves** every update to **S3** `raw_locations`, in a folder per 10-minute slice.

<details>
<summary>Edge cases: bad GPS, offline buffering</summary>

- **Bad GPS:** impossible coordinates or accuracy worse than 100 m get **400**.
- **Buffered while offline:** a `device_time` over 30 s old also gets **400**: it isn't current supply.

</details>

**FR2 Aggregate the live window** (decisions 1, 2)
1. **Flink groups updates by driver** and **keeps the latest cell** in each minute.
2. When a driver first reports in a minute or changes cell, **Flink updates the counts** of the tiles involved.
3. Every second, **Flink overwrites** each changed tile's counts in **Redis** `live_tile` and **publishes** the same frame on the tile's channel, in one `MULTI` transaction.

<details>
<summary>Edge case: late updates</summary>

- **Late update:** Flink corrects a minute until **30 s after it ends**. Anything later is **counted only in history**.

</details>

**FR3 Live map** (`GET /heatmap/live`, `WS /heatmap/live/stream`; decision 3)
1. Any **Live Service** node **maps the city or viewport to tiles** and **reads their last 20 minutes** from **Redis**, one `HGETALL` per tile.
2. For a subscription, the node first **subscribes to the tiles' Redis channels**, so it misses nothing after the read, then **sends the 20 minutes** and **caches those tiles** while anyone watches.
3. When a frame arrives, the **Live Service compares it** with its cached copy, **encodes the changed cells once**, and **pushes the same bytes** to everyone on that tile.

<details>
<summary>Edge cases: lost messages, empty tiles, stalled pipeline</summary>

- **Lost pub/sub message:** the next frame corrects it. For quiet tiles, nodes **compare their cache with Redis every 30 s**.
- **Last driver leaves a tile:** the client **shows it empty** once `newest_minute` moves on without a new frame.
- **Pipeline stalled:** reads return the 20 minutes **up to `newest_minute`**, not up to now, so the map doesn't drain. Clients show **"stale"** when `updated_at` is over 30 s old.

</details>

**Counting history** (decisions 4, 5; feeds FR4 and FR5)
1. Once the S3 Sink has saved a whole 10-minute slice, a background worker in the **History Service claims it** with a lease in **Postgres** `history_slices`.
2. The worker has **ClickHouse read the slice from S3**, **keep each driver's last update per minute**, **count drivers per cell**, and **insert** the result into `heatmap_1m` under a new `run_id`.
3. Once every serving replica has the rows, the worker **sets the slice's `run_id`** in **Postgres**, which makes them visible.

A slice is normally visible within 25 minutes. **A recount is the same three steps.**

**FR4 History** (`GET /heatmap/history`)
1. The **History Service rejects** a `to` less than 1 hour ago, **maps the area to tiles**, and **looks up the visible run** of each slice.
2. It **queries ClickHouse** `heatmap_1m` with one range scan per tile, reading only those runs, and **averages by hour** if asked (the hour's sum ÷ 60).

**FR5 Export** (`POST /heatmap/exports`, then poll)
1. The **History Service** applies FR4's checks, **inserts a job** in **Postgres** `export_jobs`, and returns its ID.
2. A background worker in the **History Service claims the oldest job** with a 5-minute lease, so another can redo it if this one dies. After 3 attempts the job fails and alerts.
3. For each day, the worker has **ClickHouse run FR4's query** and **write one file** straight to **S3**.
4. The worker **marks the job done**, and status calls return **presigned S3 links** (temporary signed URLs).

## 9. Deep Dive

### Component tech choices
Section 3 covers the frames, Redis and raw updates in S3. The rest is routine:

<details>
<summary>Routine choices: HTTP, Kafka, Flink, WebSocket, ClickHouse</summary>

- **Publishing: HTTP POST**, not WebSocket, unless the app already keeps one open. Updates are one-way and only every 5 s, so **any Ingest node can take any update**, with no connections to move on a deploy.
- **Eligibility: a local copy**, not **100k calls/s** to another team's service.
- **Accepted updates: Kafka**, not Redis. Flink and the S3 Sink each read at their own pace and can **reread what they missed**.
- **Live counting: Flink**, not our own service. It already **regroups from driver to tile and recovers its state**.
- **Push: WebSocket**, not SSE. The client **changes its viewport on the same connection**, and frames are **binary**, which SSE can't carry without ~33% overhead.
- **History counts: ClickHouse**, not Postgres (too slow for exports of **billions of counts**) or Parquet files in S3 (hard to query within **5 s**).
- **Counting history: ClickHouse**, not Spark. A slice is only **~3 GB** and one group-by.

</details>

### Why tiles (decision 3)
Decision 3 rules out one frame per viewport. The other units:

| One frame per | Frames per viewer, up to | Result |
|---|---|---|
| Cell | **~5k/s** for the largest city | Too many messages |
| City | 1/s | Viewers of a few streets get the whole city |
| **Tile** (chosen) | ~15–20/s for the largest city | **Shared by its viewers**; moving the map sends only new tiles |

### Availability: stale rather than blank
The main risk is **Flink and Redis, which every frame passes through**.
- **The map goes stale, not blank,** when Flink stops, since Redis data doesn't expire. Flink restarts from its last checkpoint (a saved copy of its state and Kafka position) in ~1 min. **Page when `updated_at` is over 2 min old.**
- **Redis fails over to a replica** in seconds. If it loses everything, restart Flink: its state holds the last 20 minutes of counts, and it **writes them all on startup**.
- **The two paths fail separately.** If Flink stops, history is still counted. If S3, ClickHouse or Postgres stops, the live map keeps working.
- **The last known eligibility is used** while the Driver State Service is down.

### Durability: every accepted update can be recounted
The main risk is **an update that was accepted but hasn't reached S3 yet**.
- **202 only after Kafka has copies in several zones.** Assumed: multi-AZ Kafka stays up; if not, publishing fails.
- **Kafka keeps updates for 3 days,** so the S3 Sink can be down over a weekend. **Page at 10 min behind.**
- **S3 is the record.** After a counting bug, recounting a month from it takes ~15 h (~100B updates at an assumed 2M/s).

### Fault tolerance: no driver counted twice or lost
The main risk is **the same update, or the same work, arriving twice**. Decision 1 settles duplicate updates, and decision 2 settles frames that Flink writes again. What remains:
- **A history worker dies, or two count the same slice:** another worker starts **a new run**. Only the run in `history_slices` is visible, so leftover rows are never read.
- **Counting falls behind:** uncounted slices return **503**, since missing data would look like no drivers. **Page when a slice isn't visible 40 min after it ends.**

### Performance
Naive: count raw updates on each read. Decisions 2 and 3 replace that for the live map. History needs two more things:
- **Counts sorted by tile, then minute,** so a page reads only its own rows, at most ~6M counts.
- **A second ClickHouse replica for exports and counting,** so they don't slow queries.

### Scalability
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Push traffic:** as a minute starts, nearly every cell changes each second for ~5 s: up to 20 KB/s per viewer (the largest city's 5k cells × 4 B). | ~20 Live Service nodes with 10k connections each: at most **1.6 Gbps per node**. After that, **only changed cells** are sent. | Full frames every second: the peak rate all the time. |
| **A crowded tile:** 25k drivers. | Updates are **spread by driver** first, so the tile's Flink task gets only first reports and cell changes, at most ~5k/s. | Partitioning by cell or city: a busy one overloads its partition. |

The gateway and the Ingest Service scale out. The rest is small: ~50 MB in Redis and, over 13 months, ~70 TB in S3 and ~140 GB in ClickHouse.

When a Live Service node dies, its 10k viewers reload up to 400 KB each, so clients **reconnect after a random 0–30 s**.

**Larger scope:** one region serves all drivers, since a ~200 ms trip fits in 3 s. More regions would each run a copy for their own cities.
