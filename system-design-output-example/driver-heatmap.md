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
| **Consistency vs. availability** | **Location updates: CP.** Without Kafka's ack the update fails; acceptable, since the next one comes 5 s later. **Creating an export: CP.** If Postgres is unreachable it fails, and the user retries; it isn't urgent. **Eligibility, live map and history: AP**, eventual. |
| **Performance** | An accepted update is on the live map within **3 s** (p95). Live read p95 **< 500 ms**. History p95 **< 5 s** per page. 95% of exports done within **30 min**, without slowing the live map. |

**Picked**
| Requirement | Target |
|---|---|
| **Availability** | Live map and publishing **99.9%**; the map goes **stale rather than blank** when the pipeline stops. |
| **Durability** | **No accepted update lost**, and history can be **recounted from raw updates** for as long as it's kept. |
| **Fault tolerance** | **No driver counted twice or lost** in history after duplicates, late updates, crashes or retries. The newest live minute may be approximate. |

**Not prioritized:** correctness (decisions 1 and 5), security (access rules in section 5), audit (nothing here needs a trail), fairness (a per-user export limit is enough), low cost (~70 TB in S3 is the largest store).

## 3. Key Decisions

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | A driver sends ~12 updates a minute, sometimes twice, and may cross several cells. | Count each driver **once per minute, in their last cell**. | Counting updates: ~12× too high. Counting a driver in every cell they touched: the map shows more drivers than exist. | A cell a driver only passed through doesn't show them |
| 2 | An update must show within 3 s, but a minute takes 60 s to finish. | **Show the minute while it fills**: every second, write a **frame** (the driver count of each non-empty cell) for each tile that changed. A frame holds **full counts** and replaces the last one. | Waiting for the minute to end: over 60 s. Writing +1/−1 changes: a resend after a crash counts twice. | The newest minute is too low for its first ~5 s, until every driver has reported |
| 3 | 200k viewers look at different viewports. | Build frames **per tile**, not per viewer. Keep the last 20 minutes in **Redis**, which also **notifies Live Service nodes** of each new frame (pub/sub), so any node can serve any viewer. | One result per viewport: up to 200k to build every second (section 9 also compares cells and cities). A Kafka topic of frames, with all 20 minutes in every node's memory: a restarted node must reread ~1 GB to rebuild ~50 MB. | Viewers also get cells just outside their view; pub/sub can lose a message, so nodes recheck Redis every 30 s |
| 4 | The live map must be fast, but history must be complete and recountable. | **Count history separately, from raw updates kept in S3.** | Saving live frames as history: it would miss late updates, and a counting bug could never be repaired. | Two sets of counting rules, so history can differ slightly from the live map; 13 months of driver movements to protect |
| 5 | Analysts must never see a half-loaded window, or old and new counts mixed after a recount. | Count in **10-minute slices**, each written under a new `run_id`. A slice becomes visible when **`history_slices` points to that run**. | Overwriting rows in place: queries would see a mix. Hourly slices: at 11:05 a query may ask for 10:00–10:05, only 5 min after that hour ended. | A window with an uncounted slice gets 503 |
| 6 | Device clocks can be wrong, so which minute does an update belong to? | The minute of the **server's receive time**. | Device time: a wrong clock puts a driver in the wrong minute, or in the future. | Network delay can move an update into the next minute |

## 4. Constraints
Expected growth is already included. Driver numbers are given; the rest are assumptions.

- **Traffic:**
  - 2M drivers a day; **500k online** at peak (200k average, assumed), one update every 5 s: **100k updates/s** peak, 40k/s average.
  - **200k live viewers** connected at peak; 5k live reads/s.
  - 50 history queries/s; 1,000 exports/day.
- **Data:**
  - An update is ~200 B (~50 B in compressed Parquet). ~150k non-empty cells at peak (60k average), ~5k of them in the largest city.
  - Raw updates and 1-minute counts are kept **13 months**, so a month can be compared with the same month last year.

## 5. API
`area` means `city_id=sf` or `bbox=min_lng,min_lat,max_lng,max_lat`. `frame` means `{tile, minute, cells: [{cell, drivers}]}`.

**Publish (FR1)**
- `POST /drivers/me/locations {latitude, longitude, accuracy_meters, device_time} -> 202`. 403 if the driver isn't eligible. The app **never retries**: its next update replaces this one.

**Live map (FR3)**
- `GET /heatmap/live?area -> {newest_minute, updated_at // last write by Flink, frames}`: the last 20 minutes, including the current one, at most 60 tiles.
- `WS /heatmap/live/stream?area -> frame`: the last 20 minutes, then **only the cells that changed**, each with its new count (0 if it emptied). `newest_minute` and `updated_at` follow every 10 s and when a minute starts.

**History (FR4)**
- `GET /heatmap/history?area&from&to&granularity=1m|1h&cursor -> {buckets: [{bucket_start, cells: [{cell, drivers // 1h: average per minute}]}], next_cursor}`. 400 if `to` is less than 1 hour ago; **503** if a slice isn't counted yet.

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
- **Privacy:** the live map **leaves out cells with 1–2 drivers**, so no one can follow a lone driver. Only the counting jobs can read raw updates.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `driver_status` (external, from the Driver State Service) | driver_id (key), eligible (online and allowed on the map). Compacted (keeps the latest message per key) |
| Kafka `driver_locations` | driver_id (partition key), latitude, longitude, cell, received_at (server time). Kept 3 days |
| Redis `live_tile:{tile}` (hash) | minute mod 20 (field), so a new minute overwrites the one 20 minutes before → {minute, cells [{cell, drivers}]}. No expiry; readers skip minutes over 20 before `newest_minute` |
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
Blue: client. Green: our services. Yellow: queues and stores. Gray: external. Not drawn: the client downloads export files straight from S3 with presigned links (temporary signed URLs), so large files skip the gateway.

## 8. How Each Functional Requirement Works

**FR1 Publish** (`POST /drivers/me/locations`)
1. The **Ingest Service checks eligibility** in an in-memory copy of `driver_status`, which it keeps current from Kafka.
2. It **computes the cell**, stamps its receive time (decision 6), **publishes** to **Kafka** `driver_locations`, partitioned by `driver_id`, and returns 202 after Kafka's ack.
3. The **S3 Sink** (Kafka Connect), a separate consumer from Flink, **saves** every update to **S3** `raw_locations`, in a folder per 10-minute slice of receive time.

<details>
<summary>Edge cases: bad GPS, offline buffering, slow Kafka</summary>

- **Bad GPS:** an update with impossible coordinates or accuracy worse than 100 m gets **400** and isn't counted.
- **Buffered while offline:** an update whose `device_time` is over 30 s old also gets **400**, since it isn't current supply.
- **Slow Kafka:** the Ingest Service gives up after 2 s and returns **503**.

</details>

**FR2 Aggregate the live window** (decisions 1, 2)
1. **Flink groups updates by driver** and **keeps the latest cell** in each minute.
2. When a driver first reports in a minute or changes cell, **Flink updates the counts** of the tiles involved.
3. Every second, **Flink overwrites** the full counts of each changed tile in **Redis** `live_tile` and **publishes** the same frame on the tile's channel, in one `MULTI` transaction.

<details>
<summary>Edge case: late updates</summary>

- **Late update:** Flink keeps each minute open for **30 s after it ends** and corrects its frames. Anything later is missing from the live map, but **still counted in history**.

</details>

**FR3 Live map** (`GET /heatmap/live`, `WS /heatmap/live/stream`; decision 3)
1. Any **Live Service** node **maps the city or viewport to tiles** and **reads their last 20 minutes** from **Redis**, one `HGETALL` per tile.
2. For a subscription, the node first **subscribes to the tiles' Redis channels**, so it misses nothing after the read. It then **sends the 20 minutes** and **caches those tiles** while anyone watches them.
3. When a new frame arrives, the **Live Service compares it** with its cached copy, **encodes the changed cells once**, and **pushes the same bytes** to every connection on that tile.

<details>
<summary>Edge cases: slow clients, lost messages, empty tiles, stalled pipeline</summary>

- **Slow client:** if its unsent changes pile up, the node **disconnects it**. It reconnects to any node and gets the last 20 minutes again.
- **Lost pub/sub message:** the tile's next frame corrects it, since frames hold full counts. For a tile that stays quiet, nodes **compare their cache with Redis every 30 s**.
- **Last driver leaves a tile:** it gets no frame in the next minute, so the client **shows it empty** once `newest_minute` moves on.
- **Pipeline stalled:** reads return the 20 minutes **up to `newest_minute`**, not up to now, so the map doesn't drain. Clients show **"stale"** when `updated_at` is over 30 s old.

</details>

**Counting history** (decisions 4, 5; feeds FR4 and FR5)
1. Once the S3 Sink has saved everything received in a 10-minute slice, a background worker in the **History Service claims the slice** with a lease in **Postgres** `history_slices`.
2. The worker has **ClickHouse read the slice from S3**, **keep each driver's last update per minute**, **count drivers per cell**, and **insert** the result into `heatmap_1m` under a new `run_id`.
3. Once every serving replica has the rows, the worker **sets the slice's `run_id`** in **Postgres**, which makes them visible. Rows of the previous run are deleted later.

A slice is normally visible within 25 minutes of ending, well inside the 1-hour rule. **A recount is the same three steps** for an old slice.

**FR4 History** (`GET /heatmap/history`)
1. The **History Service rejects** a `to` less than 1 hour ago, **maps the area to tiles**, and **looks up the visible run** of each slice.
2. It **queries ClickHouse** `heatmap_1m` with one range scan per tile, reading only those runs, and **averages by hour** if asked (the hour's sum ÷ 60).

**FR5 Export** (`POST /heatmap/exports`, then poll)
1. The **History Service** applies FR4's checks, **inserts a job** in **Postgres** `export_jobs`, and returns its ID.
2. A background worker in the **History Service claims the oldest job** with a 5-minute lease, which it renews while it works.
3. For each day, the worker has **ClickHouse run FR4's query** and **write one file** straight to **S3**.
4. The worker **marks the job done**, and the next status call returns **presigned S3 links**.

## 9. Deep Dive

### Component tech choices
Section 3 covers the frames, Redis and the raw updates in S3. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: HTTP, Kafka, Flink, WebSocket, ClickHouse, Postgres</summary>

- **Publishing: HTTP POST**, not WebSocket. Updates are one-way and only every 5 s, so **any Ingest node can take any update**, with no connections to move on a deploy. If the driver app already keeps a connection open (e.g. for dispatch), send updates over that instead.
- **Eligibility: a local copy**, not a call per update, which would put **100k calls/s** on another team's service.
- **Accepted updates: Kafka**, not Redis. Flink and the S3 Sink **each read at their own pace**, and a restarted one can **reread what it missed**.
- **Live counting: Flink**, not our own service. Flink already **regroups from driver to tile and recovers its state** after a crash.
- **Push: WebSocket**, not SSE. The client **changes its viewport on the same connection**, and frames are **binary**, which SSE can't carry without ~33% overhead.
- **History counts: ClickHouse**, not Postgres or Parquet files in S3. A large export reads **billions of counts**, too slow in Postgres. Querying S3 files directly makes **5 s per page at 50 queries/s** hard to meet.
- **Counting history: ClickHouse**, not Spark. A slice is **~3 GB** and one group-by, so it needs no second cluster.
- **Export queue: Postgres**, not SQS. Job status **needs a table anyway**.

</details>

### Why tiles (decision 3)
A tile is a fixed unit between a cell and a viewport, so one frame serves everyone looking at that area.

| One frame per | Frames per viewer, up to | Result |
|---|---|---|
| Cell | **~5k/s** for the largest city | Too many messages and subscriptions |
| Viewport | 1/s | Almost nothing is shared between viewers |
| City | 1/s | A viewer of a few streets gets the whole city |
| **Tile** (chosen) | ~15–20/s for the largest city | **Shared by its viewers**; moving the map sends only the new tiles |

### Availability: stale rather than blank
The main risk is **Flink and Redis, which every frame passes through**.
- **The map goes stale, not blank,** when Flink stops: Redis still holds the last 20 minutes, with no expiry. Flink restarts from its last checkpoint (a saved copy of its state and Kafka position, every 30 s) in ~1 min. **Page when `updated_at` is over 2 min old.**
- **Redis fails over to a replica** in seconds. If it loses everything, restarting Flink refills it in ~1 min: Flink keeps the last 20 minutes of counts in its state and **writes them all on startup**. Meanwhile, nodes keep the tiles they have cached.
- **The two paths fail separately.** If Flink stops, history is still counted from S3. If S3, ClickHouse or Postgres stops, the live map keeps working; nodes hold `city_tiles` in memory.
- **The last known eligibility is used** while the Driver State Service is down. Drivers who come online meanwhile don't appear until it's back.

### Durability: every accepted update can be recounted
The main risk is **an update that was accepted but hasn't reached S3 yet**.
- **202 only after Kafka has copies in several zones.** Assumed: multi-AZ Kafka stays up; if it doesn't, publishing fails and the map goes stale.
- **Kafka keeps updates for 3 days,** so the S3 Sink can be down over a weekend without loss. **Page when it's 10 min behind,** since history slices wait for it.
- **S3 is the record; everything else can be rebuilt:** ClickHouse from S3, and Redis from Flink's state. After a counting bug, recounting a month takes ~15 h (~100B updates at an assumed 2M/s).

### Fault tolerance: no driver counted twice or lost
The main risk is **the same update, or the same work, arriving twice**. Decision 1 settles duplicate updates, including files the S3 Sink writes twice: only a driver's last update in a minute counts. Decision 2 settles frames that Flink writes again. What remains:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **A history worker dies, or two count the same slice.** | Its lease expires and another worker starts **a new run**. Only the run in `history_slices` is visible, so leftover rows are never read. | Deleting the partial rows first: queries could see the gap. |
| **Counting falls behind.** | Uncounted slices return **503, not zeros**. **Page when a slice isn't visible 40 min after it ends.** | Serving what's there: missing data looks like no drivers. |
| **An export worker dies.** | Its **lease expires**, and another worker redoes the job, overwriting the same files. After 3 attempts the job fails and alerts. | — |

### Performance
Naive: store every update, and count by cell on each read. Decisions 2 and 3 replace that for the live map. History needs two more things:
- **Counts sorted by tile, then minute,** so a page reads only its own rows: at most ~6M counts, even for hourly averages.
- **A second ClickHouse replica for exports and counting,** so they don't slow queries.

### Scalability
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Push traffic:** when a minute starts, nearly every cell changes each second for ~5 s, up to 20 KB/s per viewer (the largest city's 5k cells × 4 B). | ~20 Live Service nodes with 10k connections each: at most **1.6 Gbps per node**, even if everyone watches the largest city. After that, **only cells a driver entered or left** are sent. | Sending full frames every second: the peak rate all the time. |
| **A crowded tile:** 25k drivers. | Updates are **spread by driver** first, so the tile's Flink task gets only first reports and cell changes: ~5k/s at the start of a minute, then a few hundred. | Partitioning updates by cell or city: a busy one would overload its partition. |
| **A popular tile in Redis.** | A node serves the tiles its viewers watch **from its cache**, so Redis gets one read per node, not per viewer. | Reading Redis for every viewer: up to 400 KB each time. |
| **A Live Service node dies:** 10k viewers reconnect, × up to 400 KB for 20 minutes. | Any node can take them. Clients wait **a random 0–30 s**, which adds under 100 Mbps per remaining node. | — |

The gateway and the Ingest Service scale out with updates. The rest is small: ~20 MB/s into Kafka, ~50 MB in Redis, and, over 13 months, ~70 TB of raw updates in S3 and ~140 GB of counts in ClickHouse.

**Larger scope:** one region serves all drivers, since a ~200 ms trip fits in the 3 s target. For more regions, run a copy of the system in each and send every city to its nearest one.
