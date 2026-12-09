# Real-time Air Traffic Control Design Doc

## 1. Functional Requirements
- **FR1** Aircraft **report their position** (latitude, longitude, altitude, speed, heading) **every second**.
- **FR2** Controller screens **show the live position** of all tracked aircraft.
- **FR3** The system **detects separation violations** (two aircraft too close in 3D) and **alerts controllers**.
- **FR4** Controllers **look up a flight's details** and its **track over the last 24 h**.
- **Assumption:** two aircraft are too close when they are within 3 nautical miles (NM) near airports, or 5 NM elsewhere, horizontally **and** 1,000 ft vertically.
- **Out of scope:** more than one facility, ground stations (another team), changing how often aircraft report, filing flight plans, spoofed reports, aircraft on the ground, predicting violations, advice on resolving them, long-term track storage, own user/auth.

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

**Not prioritized:** availability (covered under fault tolerance), durability (the next report replaces a lost one), audit (alerts are saved, nothing more is required), security (closed network), fairness (every screen gets the same data), low cost (a handful of servers).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | No two aircraft may get too close unnoticed, even if one stops reporting. | **Every second, compare all pairs**, with every aircraft moved to **the same instant**. | Checking an aircraft only when it reports: one that goes silent is never checked again at its likely position. | Controllers are alerted once the limit is broken, not before; a wider alert distance would warn earlier |
| 2 | Screens and alerts need the same fresh positions, without waiting for a database or for each other. | **The latest positions are in Redis**, kept current by **their own Kafka consumer**. The Display Service and Conflict Detector both **read them there**. | Each service building its own copy from Kafka: the same logic twice, and the two can disagree. One service for both: a stuck check would freeze the screens. Reading from Postgres: live reads would compete with history writes. | Both depend on Redis: while it fails over (~10 s), positions and alerts stop, and screens say so |
| 3 | A broken pipeline looks just like a quiet sky. | **Heartbeats travel the same path as reports**, and **the screen itself** warns when they get old. | Watching Kafka consumer lag: it stays at 0 when reports stop arriving. | A brief stall shows a warning |
| 4 | Connections and servers fail mid-stream. | **Every connection starts with a full snapshot** from Redis, so **any Display Service instance** can serve any screen. | Replaying missed messages: needs sequence numbers, to deliver positions that are already old. | A few seconds without updates while a screen reconnects |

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
- `GET /airspace/stream -> text/event-stream`: first a `snapshot`, then an `update` every 250 ms with the aircraft that changed. Both contain:
  - `aircraft:[{aircraft_id, flight_number, position, status // active, estimated (reports are missing) or lost}]`
  - `alerts:[{aircraft_ids // the pair that is too close}]`: always **all active ones**
  - `health:{positions_as_of // newest heartbeat, alerts_as_of // data time of the last completed check, silent_stations}`

**Look up a flight (FR4)**
- `GET /aircraft/{aircraft_id} -> {last_position, flight_plan // null if none was filed}`
- `GET /aircraft/{aircraft_id}/track?from&to&cursor -> {positions, next_cursor}`

<details>
<summary>Past alerts, paging, and access rules</summary>

- **Past alerts:** `GET /alerts?from&to&cursor -> {alerts, next_cursor}`, 100 per page.
- **Paging:** **a cursor** (the last item's time), since new rows keep arriving. Tracks return up to 5,000 positions per page.
- **Access:** **controllers only**, identified by the facility's login.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `position_reports` (one partition, so reports and heartbeats stay in order; ~225 KB/s is far below its limit) | aircraft_id, flight_number, position, station_id. Heartbeats: station_id, heard_at |
| Redis `positions` (hash) | aircraft_id (key), flight_number, position |
| Redis `stations_heard` (hash) | station_id (key), heard_at. The newest one is `positions_as_of` |
| Kafka `conflict_checks` (one message per check, even if it finds nothing) | detector_id, data_as_of (`positions_as_of` when it read Redis), alerts: [aircraft_ids] |
| Postgres `track_points` (TimescaleDB extension, partitioned by hour) | aircraft_id + report_time (PK), lat, lng, altitude, speed, heading |
| Postgres `flight_plans` | flight_id (PK), flight_number + departure_time (index), aircraft_type, origin, destination |
| Postgres `zones` | zone_id (PK), boundary, min_separation_nm (3 or 5) |
| Postgres `conflict_alerts` | alert_id (PK), aircraft_id_a, aircraft_id_b, detected_at (index), resolved_at |

## 7. High-Level Architecture
```mermaid
flowchart TB
  GS(["<b>Ground stations</b><br/>external, relay aircraft reports"])
  IN["<b>Ingest Service</b><br/>validates reports"]
  K[("<b>Kafka</b><br/>position reports")]
  PU["<b>Position Updater</b><br/>keeps the latest positions"]
  RD[("<b>Redis</b><br/>latest positions")]
  DS["<b>Display Service</b><br/>pushes live positions<br/>and alerts"]
  CD["<b>Conflict Detector</b><br/>checks all pairs"]
  KA[("<b>Kafka</b><br/>conflict checks")]
  AW["<b>Alert Writer</b><br/>stores alerts"]
  CL(["<b>Client</b>"])
  HW["<b>History Writer</b><br/>stores tracks"]
  PG[("<b>Postgres</b><br/>tracks, plans,<br/>zones, alerts")]
  FS["<b>Flight Service</b><br/>flight lookups"]
  FP(["<b>Flight plan system</b><br/>external"])

  GS --> IN --> K
  K --> PU --> RD
  RD --> DS --> CL
  RD --> CD --> KA
  K --> HW --> PG
  KA --> DS
  KA --> AW --> PG
  CL -->|looks up a flight| FS
  FP -->|flight plans| FS
  FS --> PG

  classDef external fill:#eeeeee,stroke:#888888,color:#222222
  classDef client fill:#dcfce7,stroke:#16a34a,color:#222222
  classDef service fill:#dbeafe,stroke:#3b82f6,color:#222222
  classDef store fill:#fef3c7,stroke:#d97706,color:#222222
  class GS,FP external
  class CL client
  class IN,PU,DS,CD,HW,AW,FS service
  class K,KA,RD,PG store
```
Green: client. Blue: our services. Yellow: stores. Gray: external systems, owned by other teams.

## 8. How Each Functional Requirement Works
**FR1 Report positions** (decision 3)
1. **Receive:** ground stations stream reports to the Ingest Service, which drops invalid ones, including any with a `report_time` over 2 s ahead or 10 s behind.
2. **Publish:** it writes the rest to Kafka, plus **a heartbeat for each station message**, even an empty one.

**FR2 Show live positions** (decisions 2, 3, 4)
1. **Update:** the Position Updater reads reports from Kafka and writes each to Redis **only if its `report_time` is newer**, so repeats and late reports change nothing. Heartbeats go to Redis too.
2. **Push:** the Display Service reads Redis every 250 ms. A screen connects to any instance and gets **a full snapshot, then changes**.
3. **Estimate:** after 3 s without a report, the position is **estimated from the last course**. After 60 s, the aircraft is marked `lost` but **stays on screen** until 10 min after its last report.
4. **Warn:** if positions or alerts are **over 4 s old**, or nothing arrives for 4 s, the screen shows a warning and **tries another Display Service instance**.

**FR3 Detect separation violations** (decisions 1, 2)
1. **Read:** every second, the Conflict Detector reads **all positions from Redis** and moves the aircraft that aren't `lost` to **the same instant**, using speed and heading.
2. **Compare:** it checks **every pair**. If both the horizontal and the vertical distance are under the limit, that's a violation.
3. **Publish:** it writes the result to Kafka `conflict_checks`, **even if it found nothing**, so a stopped detector is noticed.
4. **Alert:** the Display Service pushes every violation that **either of the two detector instances** reports to **all screens**. Separately, the Alert Writer saves it to `conflict_alerts`.

<details>
<summary>Edge cases: backlogs, lost Redis data, two updaters, flicker, duplicate alerts, a stopped detector, zone data</summary>

- **Backlog after a network stall:** ground stations send **only each aircraft's latest report**.
- **Redis loses its data:** the Position Updater **replays the last 10 min** of reports from Kafka.
- **Two Position Updater instances** both read and write every report, so one can fail without a gap. The check for a newer `report_time` is **atomic in Redis**, so they can't overwrite each other with older data.
- **Flicker:** an alert appears on the first check that finds it and clears after **3 checks in a row** without it.
- **Saving once:** both detectors report the same violation, so the Alert Writer keeps **one open row per pair** and closes it when neither reports it.
- **One detector stops:** its last result is **ignored after 4 s**, so its old alerts don't stay on screen.
- **Zones** are cached in memory. If Postgres is down at startup, a detector uses **5 NM everywhere**, the safer value.

</details>

**FR4 Look up a flight**
1. **Store:** every second, the History Writer copies new reports from Kafka to `track_points`, **skipping repeats**.
2. **Read:** the Flight Service gets the track by aircraft and time, and the flight plan by flight number and departure time.

## 9. Deep Dive

### Component tech choices
Redis and separate consumers are decision 2. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: Kafka, TimescaleDB, SSE, gRPC</summary>

- **Stream: Kafka**, not direct calls from the Ingest Service. Each consumer reads **at its own pace** and can **replay what it missed**.
- **Tracks: TimescaleDB**, not Cassandra. It's a Postgres extension, so there's **one database to run**, and dropping old hours is cheap.
- **Push: SSE**, not WebSocket. Every screen gets the same data, so traffic is **one-way**.
- **Reports: gRPC**, not WebSocket. Both ends are servers owned by different teams, and gRPC gives them **a typed contract**.

</details>

### Correctness: no missed violation (decision 1)
The main risk is **comparing positions that are out of date**. Moving every aircraft to the same instant fixes most of it. If an aircraft turns or climbs while its reports are missing, its estimate is wrong; we accept that, and screens mark it `estimated`.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Positions have different ages** when reports are missing: at 600 knots, a 10 s old one is 1.7 NM off. | **Move all aircraft to the same instant** first, using the aircraft's `report_time`. | Comparing positions as received: the error is over half the 3 NM limit. |
| **A violation is brief.** | **A check every second** is enough: even two aircraft flying head-on at 600 knots each stay within 3 NM of each other for ~18 s. | A check every 10 s: cheaper, but misses the 2 s alert target. |
| **The two aircraft are in zones with different distances.** | Use **the larger one**. | The smaller: misses violations of the larger one. |

### Fault tolerance: no silent failure (decisions 2, 3, 4)
The main risk is **a screen that looks normal but is out of date**. Heartbeats cover every step from ground station to screen, so a stop anywhere triggers the warning in FR2 step 4.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **A Display Service instance crashes or hangs.** | Its screens **reconnect to another instance**, which reads the same Redis. (If an Ingest Service instance fails, ground stations reconnect the same way.) Page when an instance is down for 30 s. | Keeping each screen's state on one instance: it's lost with the instance. |
| **A Conflict Detector instance crashes or hangs.** | **The other one's alerts still arrive**, and positions aren't affected. If both stop, screens keep showing positions and warn that alerts are old. | One detector with failover: no alerts until it takes over. |
| **Redis fails.** | **A replica takes over** in ~10 s. Meanwhile, screens keep the last picture and **show the warning**. New reports then fill any gap within a second or two. | Falling back to Postgres: positions there may be just as old, and it's a second path to test. |
| **The same bad report crashes every consumer**, since all read it. | **Each report is handled in isolation**: one that fails is skipped and counted. Page on the first. | Restart and retry: it crashes on the same report again. |
| **One ground station goes silent.** | Screens list it in **`silent_stations`**. Aircraft no other station hears show as `estimated`, then `lost`. Page after 10 s. | Hiding silent aircraft: they're still in the air. |
| **Postgres is down.** | **Positions and alerts continue**; lookups fail. Afterwards, the History Writer and Alert Writer **catch up from Kafka**. Warn when either is over 5 min behind. | Saving an alert before showing it: no database, no alerts. |

**Assumed:** Kafka (3 brokers) stays up. If it doesn't, screens show the warning and controllers fall back to manual procedures.

### Performance
Reading live positions from Redis (decision 2) meets the 1 s and 2 s targets. Tracks come from **one index range scan**, by aircraft and time.

### Scalability
One facility is small, so nothing needs sharding:
- **Conflict checks:** 500 aircraft make ~125k pairs, **~6 ms per second** of one core (~50 ns per pair, estimated).
- **Redis:** up to ~3,000 writes/s (1,500 reports/s × 2 updaters) and ~10 reads/s of all 500 positions (~75 KB each), far below one server's limit.
- **Screens:** 30 × 500 updates/s × ~100 B is ~1.5 MB/s.
- **Tracks:** up to 43M rows, ~4 GB, for 24 h.

**If requirements grow:** for several thousand aircraft, compare only **nearby ones** (a grid, or Redis `GEOSEARCH`). For more facilities, run **one copy of the system per facility**, each also tracking aircraft just outside its border. For ~99.999% availability, run **two fully separate copies** and show alerts from both.
