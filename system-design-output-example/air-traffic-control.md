# Real-time Air Traffic Control Design Doc

## 1. Functional Requirements
- **FR1** Aircraft **report their position** (latitude, longitude, altitude, speed, heading) **every second**.
- **FR2** Controller screens **show the live position** of every tracked aircraft **in their viewport** (the map area on screen).
- **FR3** The system **detects separation violations** (two aircraft too close in 3D) and **alerts controllers**.
- **FR4** Controllers **look up a flight's details** and its **track over the last 24 h**.
- **Assumption:** two aircraft are too close when they are within 3 nautical miles (NM) near airports, or 5 NM elsewhere, horizontally **and** 1,000 ft vertically.
- **Assumption:** flight plans are filed in another team's system, which loads them into our `flight_plans` table.
- **Out of scope:** more than one facility, ground stations (another team), changing how often aircraft report, spoofed reports, aircraft on the ground, predicting violations, advice on resolving them, long-term track storage, own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Live positions and alerts (FR2, FR3): AP**; an old position marked as old beats a blank screen. **Lookups (FR4): AP**, eventual. Nothing needs CP: no user action changes shared data. |
| **Performance** | Report received → on screen: p99 **< 1 s**. Alert on screen: p99 **< 2 s** after the report that shows the violation. Flight details: p95 < 300 ms. Track: p95 < 1 s per page. |

**Picked**
| Requirement | Target |
|---|---|
| **Correctness** | **No missed violation**: every two tracked aircraft that are too close are alerted. |
| **Fault tolerance** | **No silent failure**: if positions or alerts stop updating, screens say so **within 5 s**. One failed server interrupts them for **15 s** at most. |

**Not prioritized:** availability (covered under fault tolerance), durability (the next report replaces a lost one), audit (alerts are saved, nothing more is required), security (closed network), fairness (only 30 screens, all served alike), low cost (a handful of servers).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | No two aircraft may get too close unnoticed, even if one stops reporting. | **Every second, find each aircraft's neighbors** with Redis `GEOSEARCH`, then compare altitudes. | Checking an aircraft only when it reports: one that goes silent is never checked again. Comparing all pairs: 10× the aircraft means 100× the work. | Controllers are alerted once the limit is broken, not before; a wider alert distance would warn earlier |
| 2 | Screens and alerts need the same fresh positions, without waiting for a database or for each other. | **The latest positions are in Redis**, kept current by **their own Kafka consumer**. The Display Service and Conflict Detector both **read them there**. | Each service building its own copy from Kafka: the same logic twice, and the two can disagree. One service for both: a stuck check would freeze the screens. Reading from Postgres: live reads would compete with history writes. | Both depend on Redis: while it fails over (~10 s), positions and alerts stop, and screens say so |
| 3 | A broken pipeline looks just like a quiet sky. | **Heartbeats travel the same path as reports**, and **the screen itself** warns when they get old. | Watching Kafka consumer lag: it stays at 0 when reports stop arriving. | A brief stall shows a warning |
| 4 | Connections and servers fail mid-stream. | **Every connection starts with the client's viewport and a full snapshot** of it from Redis, so **any Display Service instance** can serve any screen. | Replaying missed messages: needs sequence numbers, to deliver positions that are already old. | A few seconds without updates while a screen reconnects |

## 4. Constraints
Assumed numbers for one facility, with expected growth already included.

- **Traffic:** **500 aircraft** at peak, so 500 reports/s. Each may be heard by ~3 ground stations, so ~1,500 received/s. **30 screens**; FR4 lookups ~5/s.
- **Data:** ~150 B per report; ~5k flight plans/day; tracks kept 24 h.
- **Fixed limits:** the separation distances in section 1 are set by the regulator.

## 5. API
`position` below means `{lat, lng, altitude, speed, heading, report_time // set by the aircraft}`.

**Report positions (FR1)**
- gRPC `ReportPositions(stream {station_id, reports:[{aircraft_id, flight_number // e.g. UAL123, position}]})`: one stream per ground station, with **a message every second even if it hears no aircraft**.

**Live positions and alerts (FR2, FR3)**
- `WebSocket /airspace`
  - Client sends `{viewport:{min_lat, min_lng, max_lat, max_lng}}` on connecting and **whenever the controller pans or zooms**.
  - Server answers each viewport with a `snapshot`, then sends an `update` every 250 ms with the aircraft that changed.

Server messages contain:
- `aircraft:[{aircraft_id, flight_number, position, status // active, estimated (reports are missing) or lost}]`: those **in the viewport or in an active alert**
- `removed_aircraft_ids`: left the viewport or no longer tracked, in an `update` only
- `alerts:[{aircraft_ids // the pair that is too close}]`: always **all active ones, even outside the viewport**
- `health:{positions_as_of // newest heartbeat of the slowest partition, alerts_as_of // data time of the last completed check, silent_stations}`

**Look up a flight (FR4)**
- `GET /aircraft/{aircraft_id} -> {last_position, flight_plan // null if none was filed}`
- `GET /aircraft/{aircraft_id}/track?from&to&cursor -> {positions, next_cursor}`

<details>
<summary>Past alerts, paging, and access rules</summary>

- **Past alerts:** `GET /alerts?from&to&cursor -> {alerts, next_cursor}`, 100 per page.
- **Paging:** **a cursor** (the last item's time), since new rows keep arriving. Tracks return up to 5,000 positions per page.
- **Access:** **controllers only**; the API Gateway checks the facility's login.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `position_reports` | aircraft_id (partition key), flight_number, position, station_id. Heartbeats: station_id, heard_at (sent to every partition) |
| Redis `aircraft_locations` (geo set) | aircraft_id, lat, lng (current or estimated) |
| Redis `aircraft` (hash) | aircraft_id (key), flight_number, position (last reported), status |
| Redis `heartbeats` (hash) | partition + station_id (key), heard_at |
| Redis `conflict_checks` (hash, overwritten by every check, even if it finds nothing) | detector_id (key), data_as_of (`positions_as_of` when it read Redis), alerts: [aircraft_ids] |
| Postgres `track_points` (TimescaleDB extension, partitioned by hour) | aircraft_id + report_time (PK), lat, lng, altitude, speed, heading |
| Postgres `flight_plans` | flight_id (PK), flight_number + departure_time (index), aircraft_type, origin, destination |
| Postgres `zones` | zone_id (PK), boundary, min_separation_nm (3 or 5) |
| Postgres `conflict_alerts` | alert_id (PK), aircraft_id_a + aircraft_id_b (unique while `resolved_at` is null), detected_at (index), resolved_at |

## 7. High-Level Architecture
```mermaid
flowchart TB
  GS(["<b>Ground stations</b><br/>external, relay aircraft reports"])
  CL(["<b>Client</b>"])
  GW["<b>API Gateway & LB</b><br/>auth, routing, load balancing"]
  IN["<b>Ingest Service</b><br/>validates reports"]
  K[("<b>Kafka</b><br/>position reports")]
  PU["<b>Position Updater</b><br/>keeps the latest positions"]
  RD[("<b>Redis</b><br/>latest positions<br/>and alerts")]
  DS["<b>Display Service</b><br/>pushes live positions<br/>and alerts"]
  CD["<b>Conflict Detector</b><br/>finds aircraft too close"]
  HW["<b>History Writer</b><br/>stores tracks"]
  PG[("<b>Postgres</b><br/>tracks, plans,<br/>zones, alerts")]
  FS["<b>Flight Service</b><br/>flight details and tracks"]

  GS --> GW
  CL <--> GW
  GW -->|position reports| IN --> K
  K --> PU --> RD
  RD --> DS
  GW <-->|viewport, live updates| DS
  RD <--> CD
  CD -->|alert history| PG
  K --> HW --> PG
  GW -->|flight lookups| FS
  FS --> PG

  classDef external fill:#eeeeee,stroke:#888888,color:#222222
  classDef client fill:#dcfce7,stroke:#16a34a,color:#222222
  classDef service fill:#dbeafe,stroke:#3b82f6,color:#222222
  classDef store fill:#fef3c7,stroke:#d97706,color:#222222
  class GS external
  class CL client
  class GW,IN,PU,DS,CD,HW,FS service
  class K,RD,PG store
```
Green: client. Blue: our services. Yellow: stores. Gray: external, owned by another team.

## 8. How Each Functional Requirement Works
**FR1 Report positions** (decision 2)
1. The **Ingest Service validates** reports and **publishes** them to **Kafka**, partitioned by `aircraft_id` to preserve per-aircraft order.
2. The **Position Updater consumes** them and **writes** each position to **Redis** with `GEOADD`.
3. The **History Writer**, a separate consumer, **saves** them to **Postgres** `track_points`.

**FR2 Show live positions** (decisions 2, 3, 4)
1. The **Client connects** over WebSocket to a **Display Service** instance picked by the **API Gateway & LB**, and **sends its viewport**, again on every pan or zoom.
2. The **Display Service sends a full snapshot** of that viewport from **Redis**.
3. The **Display Service reads Redis** every 250 ms and **pushes** what changed in each client's viewport.
4. If the data is over 4 s old, the **Client shows a warning** and **reconnects**.

**FR3 Detect separation violations** (decision 1)
1. Every second, the **Conflict Detector searches Redis** for the aircraft near each one with `GEOSEARCH`, **compares** their altitudes, and **writes** the violations back to Redis.
2. The **Display Service picks them up** in its next Redis read and **pushes** alerts to every **Client**, whatever its viewport.
3. The **Conflict Detector** also **saves** them to **Postgres** `conflict_alerts`, in the background, so a slow database never delays an alert.

**FR4 Look up a flight**
1. The **Flight Service reads** the track and the flight plan from **Postgres** `track_points` and `flight_plans`.

<details>
<summary>Edge cases: late reports, missing reports, flicker, duplicate alerts, lost Redis data</summary>

- **Late or repeated report:** the Position Updater **skips it** if its `report_time` isn't newer than the one in Redis. Ingest drops any that is over 2 s ahead or 10 s behind.
- **Missing reports:** after 1 s, the Position Updater **estimates the position** from the last speed and heading; after 3 s, screens mark it `estimated`. After 60 s, the aircraft is `lost`: no longer checked, but **still on screen** until 10 min after its last report.
- **Flicker:** an alert clears only after **3 checks in a row** without it.
- **Duplicate alerts:** two detector instances report the same violation, so a unique index allows only **one open row per pair**.
- **Redis loses its data:** the Position Updater **replays the last 10 min** from Kafka.

</details>

## 9. Deep Dive

### Component tech choices
Redis and separate consumers are decision 2. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: Kafka, alerts without Kafka, TimescaleDB, WebSocket, gRPC</summary>

- **Stream: Kafka**, not direct calls from the Ingest Service. Each consumer reads **at its own pace** and can **replay what it missed**.
- **Alerts: written directly** to Redis and Postgres, not through Kafka. There are few of them, and screens only need **the current ones**, so there's nothing to buffer or replay.
- **Tracks: TimescaleDB**, not Cassandra. It's a Postgres extension, so there's **one database to run**, and dropping old hours is cheap.
- **Push: WebSocket**, not SSE. Clients send a new viewport on every pan or zoom, so traffic is **two-way**. With SSE, each change would be a separate request that has to reach the instance holding the stream.
- **Reports: gRPC**, not WebSocket. Both ends are servers owned by different teams, and gRPC gives them **a typed contract**.

</details>

### Correctness: no missed violation (decision 1)
The main risk is **checking positions that are out of date**. Silent aircraft are moved along their last course, so they're still checked near where they should be. If one turns or climbs meanwhile, the estimate is wrong; we accept that, and screens mark it `estimated`.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Positions are up to a second apart:** at 600 knots, two aircraft can be ~0.33 NM closer than they look. | **Add 0.5 NM to the limit** when searching and comparing. | The exact limit: can miss a violation for a second. A few early alerts are safer. |
| **The two aircraft are in zones with different distances.** | Search within the largest limit, then apply **the larger of the two**. | The smaller: misses violations of the larger one. |
| **A violation is brief.** | **A check every second** is enough: even two aircraft flying head-on at 600 knots each stay within 3 NM of each other for ~18 s. | A check every 10 s: cheaper, but misses the 2 s alert target. |

### Fault tolerance: no silent failure (decisions 2, 3, 4)
The main risk is **a screen that looks normal but is out of date**. To catch it, Ingest publishes **a heartbeat for every ground station message**, even an empty one, to each Kafka partition. The Position Updater copies it to Redis, and the Conflict Detector stamps each result with it, **even when it finds no violation**. A stop anywhere therefore makes the data look old, which triggers the warning in FR2 step 4.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **A Display Service instance crashes or hangs.** | Its screens **reconnect to another instance** and **resend their viewport**; it reads the same Redis. (If an Ingest Service instance fails, ground stations reconnect the same way.) Page when an instance is down for 30 s. | Saving viewports in Redis: a write on every pan, for something the client already knows. |
| **A Position Updater instance crashes.** | Kafka gives its partitions to **another instance** in ~10 s, and screens show the warning until then. | Two instances writing the same data: no gap, but they must not overwrite each other. |
| **A Conflict Detector instance crashes or hangs.** | Two run at once, so **the other one's alerts still arrive**. A result over 4 s old is ignored. If both stop, screens keep showing positions and warn that alerts are old. | One detector with failover: no alerts until it takes over. |
| **Redis fails.** | **A replica takes over** in ~10 s. Meanwhile, screens keep the last picture and **show the warning**. New reports then fill any gap within a second or two. | Falling back to Postgres: positions there may be just as old, and it's a second path to test. |
| **The same bad report crashes every consumer**, since all read it. | **Each report is handled in isolation**: one that fails is skipped and counted. Page on the first. | Restart and retry: it crashes on the same report again. |
| **One ground station goes silent.** | Screens list it in **`silent_stations`**. Aircraft no other station hears show as `estimated`, then `lost`. Page after 10 s. | Hiding silent aircraft: they're still in the air. |
| **Postgres is down.** | **Positions and alerts continue**, since the detector keeps `zones` in memory; lookups fail. Afterwards, the History Writer **catches up from Kafka**, and the detector **retries unsaved alerts** from memory (a restart loses them from the history only). Warn when either is over 5 min behind. | Saving an alert before showing it: no database, no alerts. |

**Assumed:** Kafka (3 brokers) and the API Gateway & LB (2 instances) stay up. If either doesn't, screens show the warning and controllers fall back to manual procedures.

### Performance
Reading live positions from Redis (decision 2) meets the 1 s and 2 s targets. Tracks come from **one index range scan**, by aircraft and time.

### Scalability
One facility is small, so nothing needs sharding:
- **Conflict checks:** 500 aircraft × 2 detectors is 1,000 `GEOSEARCH`es/s.
- **Redis:** that plus ~1,500 reports/s and 8 full reads/s from 2 Display Service instances (~75 KB each), far below one server's limit.
- **Screens:** at most 30 × 500 updates/s × ~100 B, ~1.5 MB/s, if every viewport shows every aircraft. Each instance reads Redis once per update and **filters by viewport in memory**.
- **Tracks:** up to 43M rows, ~4 GB, for 24 h.

**If requirements grow:** for more facilities, run **one copy of the system per facility**, each also tracking aircraft just outside its border. For ~99.999% availability, run **two fully separate copies** and show alerts from both.
