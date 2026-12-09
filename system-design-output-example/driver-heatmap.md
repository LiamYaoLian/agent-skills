# Driver Location Heatmap Design Doc

## 1. Functional Requirements
- **FR1** Drivers **publish location updates** while they are **online and eligible** to appear on the supply map.
- **FR2** The platform **aggregates** accepted updates into small map cells, per **1 minute**, for the most recent **20 minutes**.
- **FR3** Map and dashboard clients **read** the recent heatmap for a city or viewport, and **subscribe** to live refresh.
- **FR4** The platform **queries older windows** for analysis, if the window ends **at least 1 hour ago**.
- **FR5** Users request **asynchronous downloads** of historical aggregates over large time ranges.
- **Assumptions:** a cell is an H3 hexagon (a public grid that nests small hexagons in larger ones) of ~0.7 km², resolution 8. Data between 20 and 60 minutes old is served by neither FR3 nor FR4.
- **Out of scope:** dispatch, demand heatmaps and surge pricing, tracking one driver, export-done notifications, deciding who is eligible (the Driver State Service, another team's), own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Location updates: CP.** Without Kafka's ack the update fails; acceptable, since the next one comes 4 s later. **Eligibility: AP**, seconds stale. **Live map: AP**, eventual. **History: AP**; it serves only minutes that no longer change. **Creating an export: CP.** If the Postgres primary is unreachable it fails, and the user retries; it isn't urgent. |
| **Performance** | Live refresh: a minute reaches subscribers within **15 s** of ending (p99). Live read p99 **< 200 ms**. Publish p99 **< 100 ms**. History p95 **< 2 s** per page. Exports: 95% done within **30 min**. |

**Picked**
| Requirement | Target |
|---|---|
| **Availability** | Live map **99.9%**, and **stale rather than blank** when the pipeline stops. Publishing 99.95%. |
| **Fault tolerance** | **No driver counted twice or lost** in history after a crash or retry; under 0.1% of updates dropped as late. |
| **Security** | **No one can follow a driver**: raw locations kept at most 7 days, no driver IDs in aggregates, cells with 1–2 drivers hidden. |

**Not prioritized:** correctness (covered by decision 1 and Fault tolerance), durability (replicated Kafka and ClickHouse are enough), audit (`export_jobs` records who exported what), fairness (per-user export limits), low cost (aggregates are only ~1.5 GB/day).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | A driver sends ~15 updates a minute and may cross several cells. | Count each driver **once per minute, in their last cell**. Larger cells are then **plain sums** of smaller ones. | Counting updates: ~15× too high. Distinct drivers per cell: a driver who crosses 3 cells counts 3 times, and sums are wrong. | A cell a driver only passed through doesn't show them |
| 2 | 200k viewers look at different viewports, and each needs every new minute within 15 s. | Precompute **one frame per tile per minute**; **every Live node holds the whole window in memory** and pushes the same frame to everyone on that tile. | Grouping raw updates on read: ~300M rows per 20 minutes. Polling every 5 s: 40k requests/s, mostly for nothing new. One payload per viewport: 200k to build each minute. | Viewers get whole tiles, including cells just outside their view |
| 3 | Updates arrive late, so when is a minute finished? | Use the **server's receive time**, close the minute **5 s after it ends**, and **never reopen it**. | Device time: wrong clocks and points buffered offline would keep minutes open. Reopening: moving a driver between cells means correcting two tiles. | Late updates are dropped |
| 4 | The live map needs speed, history needs exact counts, and the stream processor can crash and redo work. | **One transactional stream read two ways**: live reads frames **before they commit**, history reads **only committed** ones. | Both wait for the commit: up to 30 s, over the 15 s target. Neither waits: a redone minute can leave a driver in two cells for good. | After a crash, the live map may show a frame that is then corrected |
| 5 | An analyst must never get a half-loaded window. | History opens only up to **`sealed_until`**, the point before which **every minute is fully loaded**. | Trusting the 1-hour rule alone: during a long outage, missing minutes would look like no drivers. | Queries get 409 while loading is over an hour behind |
| 6 | Supply history is useful for years, but raw locations are personal data. | **Drop the driver ID before anything is stored long term**, and hide cells with **fewer than 3 drivers**. | Keeping raw updates: years of each driver's movements in one place. | After 7 days, history can't be recomputed with new rules or smaller cells |

**Tile:** a cell's resolution-5 parent hexagon (~250 km², 343 cells). **Frame:** the driver count of each non-empty cell in one tile for one minute.

## 4. Constraints
Assumed numbers, with expected growth already included.

- **Traffic:**
  - 1M drivers online at peak (400k average), one update every 4 s: **250k updates/s** peak, 100k/s average.
  - **200k live viewers** connected at peak; 5k live reads/s.
  - 50 history queries/s; 1,000 exports/day.
- **Data:**
  - ~1,000 cities; an update is ~200 B; **~300k non-empty cells** per minute at peak.
  - Kept: 1-minute counts 13 months, hourly counts 5 years, export files 7 days.
- **Fixed limits:** raw locations may be kept **at most 7 days** (privacy policy).

## 5. API
**Publish (FR1)**
- `POST /drivers/me/locations {latitude, longitude, accuracy_meters, device_time, is_mock_location} -> 202`. 403 if the driver isn't eligible. On 503 the app **doesn't retry**: its next update replaces this one.

**Live map (FR3)**: `area` is `city_id=sf` or `bbox=min_lng,min_lat,max_lng,max_lat`
- `GET /heatmap/live?area&resolution=8 -> {tiles:[{tile, minutes:[{minute, cells:[{cell, drivers}]}]}]}`
- `WS /heatmap/live/stream?area&resolution&since_minute -> {tile, minute, cells}` for each new frame. A frame **replaces** any earlier one for the same tile and minute.

**History (FR4)**
- `GET /heatmap/history?area&from&to&granularity=1m|1h&resolution&cursor -> {buckets:[{bucket_start, cells:[{cell, drivers // 1h: average per minute}]}], next_cursor}`. 400 if `to` is less than 1 hour ago; **409 if `to` is after `sealed_until`**.

**Export (FR5)**
- `POST /heatmap/exports {city_ids, from, to, granularity, resolution, format} -> 202 {export_id}`, with an `Idempotency-Key` header.
- `GET /heatmap/exports/{export_id} -> {status, download_urls // one file per day of data, expires_at}`

<details>
<summary>Size caps, paging, limits, and access rules</summary>

- **Live size cap:** an area may span at most **5,000 cells** (~15 tiles at resolution 8, ~100 at 7, ~700 at 6). Beyond that, **400**: pick a coarser resolution.
- **Changing the viewport:** the client sends `{area, resolution}` on the open WebSocket.
- **Paging history:** **a cursor** (the next `bucket_start`), up to 100k cell-buckets per page, so each page seeks in the sort key instead of skipping rows. `1h` needs whole-hour `from` and `to`.
- **Export limits:** **400** above an estimated 10B rows; **429** above 3 unfinished jobs per user.
- **Access:** the gateway passes the caller's identity and roles: driver for FR1, viewer for FR3, analyst for FR4–FR5. **Exact counts below 3** need a separate ops role. Export download URLs last 24 h, and only the requester can get them.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `driver_status` (from the Driver State Service) | driver_id (key), eligible (online and allowed on the map), updated_at. Compacted (keeps the latest message per key) |
| Kafka `driver_locations` | driver_id (partition key), latitude, longitude, cell, received_at (server time, UTC). Kept 7 days |
| Kafka `heatmap_frames` | tile (partition key), minute, cells [{cell, drivers}] (empty if the tile just emptied). Written in transactions; kept 7 days |
| ClickHouse `heatmap_1m` | city_id + minute + cell (sort key), tile, drivers. ReplacingMergeTree (rows with the same key collapse into one); kept 13 months |
| ClickHouse `heatmap_1h` | city_id + hour + cell (sort key), tile, driver_minutes (sum of the hour's 1-minute counts). ReplacingMergeTree; kept 5 years |
| Postgres `seal_progress` | sealed_until (one row) |
| Postgres `export_jobs` | export_id (PK), requested_by + idempotency_key (unique), parameters (JSON), status, lease_until, attempts, created_at, finished_at |
| S3 `exports/{export_id}/{day}` | one Parquet or CSV file per day of data; deleted after 7 days |
| S3 `cell_to_city` | cell → city_id, built from city boundaries; loaded into memory by the services and ClickHouse |

## 7. High-Level Architecture
```mermaid
flowchart LR
  D[Driver app] --> GW[API Gateway<br/>auth, roles, rate limits]
  V[Map / dashboard] --> GW
  A[Analyst] --> GW
  DS[Driver State Service<br/>another team] --> KS[(Kafka<br/>driver_status)]
  KS --> IS
  GW --> IS[Ingest Service<br/>checks eligibility,<br/>finds the cell]
  IS --> KL[(Kafka<br/>driver_locations, 7 days)]
  KL --> F[Flink<br/>last cell per driver,<br/>then counts per tile]
  F -->|transactions| KF[(Kafka<br/>heatmap_frames)]
  KF -->|before commit| LS[Live Service<br/>20 min in memory,<br/>reads and WebSocket]
  GW <--> LS
  KF -->|committed only| CH[(ClickHouse<br/>1m and 1h counts)]
  SJ[Seal job, every 10 min<br/>checks loading,<br/>builds hourly counts] --> CH
  SJ --> PG[(Postgres<br/>sealed_until, export_jobs)]
  GW --> HS[History Service<br/>queries, export requests]
  HS --> CH
  HS --> PG
  EW[Export Workers] --> PG
  EW -->|run on a separate replica| CH
  CH -->|export files| S3[(S3)]
```

## 8. How Each Functional Requirement Works

**FR1 Publish** (`POST /drivers/me/locations`)
1. **Check:** the Ingest Service looks the driver up in an **in-memory copy of `driver_status`**, kept current from Kafka. Not eligible → 403.
2. **Locate:** it computes the cell and stamps **its own receive time** (decision 3).
3. **Store:** it writes to Kafka and returns 202 **only after the ack**, or 503 after 2 s.

<details>
<summary>Edge cases: bad GPS, offline buffering</summary>

- **Unusable update:** **accepted but not counted** (202, with a metric per reason) if accuracy is worse than 100 m, it's a mock location, or the cell is in no city.
- **Buffered while offline:** an update whose `device_time` is over 30 s old is **not counted**, since it isn't current supply.

</details>

**FR2 Aggregate** (decisions 1, 3, 4, 6)
1. **Reduce:** Flink groups updates by driver and keeps **only the last one in each minute**.
2. **Close:** the minute closes when Flink's watermark (the time up to which it assumes all updates have arrived) passes its end, **5 s later**. Each driver then yields one `(tile, cell, minute)` record, and **the driver ID goes no further**.
3. **Count:** Flink groups those records by tile, counts drivers per cell, and writes **one frame per tile** to `heatmap_frames`, in a transaction that commits with its next checkpoint (a saved copy of its state and Kafka position, every 30 s).
4. **Load:** ClickHouse reads **only committed frames**, in batches every few seconds, and adds each cell's `city_id`.
5. **Seal:** every 10 minutes, a job moves `sealed_until` forward to the last minute that **Flink has committed and ClickHouse has loaded**. When that completes an hour, it writes the hour's `heatmap_1h` rows **first**.

<details>
<summary>Edge cases: empty tiles, impossible jumps, how sealing checks loading</summary>

- **Tile empties:** Flink would write nothing for it, so a timer writes **an empty frame**, and viewers clear the tile.
- **Impossible jump** (over 250 km/h from the driver's last position): **ignored**, unless it persists for 30 s, in which case the old position was the wrong one.
- **Quiet Kafka partition:** left out of the watermark after 10 s, so it **can't hold every minute open**.
- **Checking that a minute is loaded:** the job takes the watermark of Flink's last committed checkpoint, notes where `heatmap_frames` ends, and waits until **every serving ClickHouse replica** has the rows up to there. A replica that was down catches up before it serves again.

</details>

**FR3 Live map** (`GET /heatmap/live`, `WS /heatmap/live/stream`; decisions 2, 4)
1. **Hold:** every Live node reads **all of `heatmap_frames`, without waiting for commits**, and keeps the latest 20 minutes. For each frame it prepares resolutions 8, 7 and 6 **once**, with and without small counts.
2. **Read:** any node maps the city or viewport to tiles and answers **from memory**.
3. **Subscribe:** any node registers the connection under its tiles and sends the current window.
4. **Push:** when a frame arrives, the node sends **the same prepared bytes** to every connection on that tile, spread over up to 5 s.

<details>
<summary>Edge cases: reconnects, node restarts, stalled pipeline</summary>

- **Reconnect:** the client sends `since_minute` and gets **only the minutes it missed**, from any node.
- **Node restart:** it reloads the last 20 minutes from Kafka (~100 MB, seconds) **before taking traffic**.
- **Pipeline stalled:** nodes keep the 20 minutes **up to the newest frame**, not up to now, so the map doesn't drain. Clients show **"stale"** when the newest minute is over 3 min old.

</details>

**FR4 History** (`GET /heatmap/history`; decision 5)
1. **Check:** the History Service rejects a `to` less than 1 hour ago, or after `sealed_until`.
2. **Query:** it reads `heatmap_1m` or `heatmap_1h` with **one range scan per city**, and sums cells up to the requested resolution. ClickHouse's `FINAL` option hides duplicate rows that haven't been merged yet.
3. **Hide:** it removes cells with fewer than 3 drivers **after summing**, unless the caller has the ops role.

**FR5 Export** (`POST /heatmap/exports`, then poll)
1. **Request:** the History Service applies FR4's checks and inserts a job. A repeated `Idempotency-Key` returns **the same job**.
2. **Claim:** an Export Worker takes the oldest job with **a 5-minute lease**, renewed while it works.
3. **Write:** for each day, it has ClickHouse run FR4's query and write **one file straight to S3**.
4. **Finish:** it marks the job done; each status call then returns fresh download URLs.

## 9. Deep Dive

### Component tech choices
In-memory live nodes and the transactional frame stream are decisions 2 and 4. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: HTTP, Kafka, Flink, ClickHouse, WebSocket, Postgres</summary>

- **Publishing: HTTP POST**, not WebSocket. Updates are one-way and only every 4 s, so **any Ingest node can take any update**, with no connections to move on a deploy. If the driver app already keeps a connection open (e.g. for dispatch), send updates over that instead.
- **Location stream: Kafka**, not Redis. Redis would hold current positions, but **a crashed minute couldn't be replayed**.
- **Stream processing: Flink**, not Kafka Streams. Flink's watermark **covers all partitions**, so one clock closes a minute everywhere.
- **History: ClickHouse**, not Druid or TimescaleDB. It **sums H3 cells in SQL and writes Parquet to S3 itself**; Druid needs a separate export path, and TimescaleDB is slower on billion-row scans.
- **Export compute: ClickHouse**, not Spark. The largest job reads **~70 GB**, well within one ClickHouse run.
- **Push: WebSocket**, not SSE. The client **changes its viewport on the same connection**.
- **Export queue: Postgres**, not SQS. Job status **needs a table anyway**.
- **Eligibility: a local copy**, not a call per update, which would put **250k calls/s** on another team's service.

</details>

### Availability: stale rather than blank
The main risk is **Flink, the one component every live frame passes through**.
- **Flink stops: the map goes stale, not blank.** Live nodes serve what they hold. Flink restarts from its checkpoint in ~1 min and catches up, since it's sized for twice the peak. **Page when the newest frame is over 2 min old.**
- **A Live node dies: any other can take its viewers,** since all hold the same window.
- **ClickHouse or Postgres down:** only history and exports stop; **the live map uses neither**.
- **Driver State Service down: Ingest uses the last known status.** Drivers who come online meanwhile don't appear until it's back.
- **Assumed:** multi-AZ Kafka stays up. If it doesn't, publishing fails and the map goes stale.

### Fault tolerance: no driver counted twice or lost (decisions 1, 3, 4, 5)
The main risk is **Flink redoing a minute after a crash**. The redone frame may differ slightly, because which updates count as late depends on arrival order. History never sees the abandoned frame, since it **never committed** (decision 4); live viewers see it **replaced**. Resent updates are harmless: only a driver's last one counts (decision 1). What remains:

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **ClickHouse loads a frame twice** after a restart. | A committed frame never changes, so the copies are **identical rows that collapse into one**. | Adding counts on insert: the copy would double them. |
| **ClickHouse falls behind.** | Frames wait in Kafka for 7 days and **`sealed_until` stops moving**. Alert when it's **over 45 min** behind. | Sealing on a timer: missing rows would be served as final. |
| **The seal job crashes halfway.** | It **rewrites the same hourly rows**, and moves `sealed_until` last. | Hourly sums kept by a materialized view: a frame loaded twice is added twice. |
| **An export worker dies.** | Its **lease expires**; another worker redoes the job, overwriting the same files. After 3 attempts it fails and alerts. | — |
| **Too many late updates** (decision 3). | Ingest gives up on Kafka after 2 s, inside the 5 s allowance, so they're rare. **Warn above 0.1%** for 5 min. | A longer allowance: every live minute would arrive later. |

### Security: no one can follow a driver (decision 6)
The main risk is **a nearly empty cell**: one driver in a rural area can be followed from minute to minute.
- **Cells with 1–2 drivers are hidden** in the live map, history and exports, except for the ops role. Accepted gap: subtracting visible cells from their parent can sometimes reveal a hidden count.
- **Only Ingest and Flink can read raw locations,** in one encrypted topic that expires after 7 days.

### Performance
Naive: store every update, and group by cell on each read. Precomputed frames in memory (decision 2) and reading before the commit (decision 4) meet the live targets. History needs three more things:
- **Sorting by city, then time,** so a page reads only its own rows.
- **Hourly counts,** so a year for one city reads ~44M rows instead of **~2.6B** (5k cells × 525k minutes).
- **A separate replica for exports,** so they don't slow queries.

### Scalability
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Push burst every minute:** 200k viewers × up to 20 KB (5,000 cells × 4 B). | 20k connections per node, so ~10 nodes. Each frame is **prepared once and shared**, and **sent over 5 s**, which keeps a node under 1 Gbps. | WebSocket's built-in compression: it compresses the same frame again for each connection. |
| **Reconnect storm** after a node dies: 20k viewers × 400 KB for a full window. | **Only missed minutes** are sent, and clients reconnect after a random delay. | — |
| **Every Live node holds everything:** 300k cells × 20 min × 16 B. | ~100 MB, and it **grows with cells, not drivers or viewers**. | Splitting tiles across nodes: one viewport would need several nodes. |
| **A crowded city.** | Updates are spread by driver, and counts by tile. After step 1, each driver is **one record a minute**, so even 50k drivers in one tile is under 1k records/s. | Counting by city: the largest city would sit on one Flink task. |
| **Large exports:** a city-year is ~2.6B rows. | **Capped at 10B rows** per job and 3 unfinished jobs per user. | — |

The rest is small: Kafka takes ~50 MB/s, Flink keeps one small record per online driver, ClickHouse loads ~5k rows/s, and 13 months of 1-minute counts is ~600 GB.
