# Real-time Air Traffic Control Design Doc

## 1. Functional Requirements
- **FR1** Aircraft **report their position** (latitude, longitude, altitude, speed, heading) at a **configurable interval**, 1–10 s, which supervisors set per airspace volume (a block of airspace with its own rules).
- **FR2** Controller screens **show the live position** of every tracked aircraft in view.
- **FR3** The system **detects separation violations in 3D**, both current and predicted up to **120 s ahead**, and **alerts controllers**.
- **FR4** Controllers **look up a flight's details** and its **track over the last 24 h**.
- **Assumption:** two aircraft violate separation when they are closer than 3 NM (near airports) or 5 NM (en route) horizontally **and** 1,000 ft vertically.
- **Out of scope:** oceanic airspace (much larger minima), ground stations and the uplink to aircraft (other teams), filing flight plans, spoofed reports, aircraft on the ground, resolving conflicts, acknowledging alerts, controller handoffs, own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Live tracks, alerts (FR2, FR3): AP**; an old position marked as old beats a blank screen. **Flight details and history (FR4): AP**, eventual. **Interval changes (FR1): CP**: if the national primary is unreachable, the change fails and the current intervals stay in force, which is safe. |
| **Performance** | Report received → on screen: p99 **< 1 s**. Alert on screen: p99 **< 2 s** after the report that reveals the conflict. Flight details: p95 < 300 ms. Track history: p95 < 1 s per page. |

**Picked**
| Requirement | Target |
|---|---|
| **Fault tolerance** | **Alerting never stops silently**: any single failure leaves it working; if it does stop, screens say so within 3 s. |
| **Correctness** | **No missed pair**: every two tracked aircraft whose current courses break separation within 120 s are alerted. |
| **Availability** | Display and alerting **99.999%** per facility (~5 min/year); FR4 and interval changes 99.9%. |

**Not prioritized:** durability (the next report replaces a lost one), audit (raw reports and alerts are kept 90 days, enough to replay an incident), security (closed network; spoofing is out of scope), fairness (no competing tenants), low cost (safety justifies double hardware).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | No single failure may hide a conflict. | Run **two independent copies ("halves") of the whole system, both live**. Screens take tracks from one and **alerts from both**. | Active-passive: no alerts while the standby notices and takes over. One cluster with replicas: a shared broker or database can stop everything. | Double hardware; an alert only one half sees may be false |
| 2 | A broken pipeline looks just like a quiet sky. | **Heartbeats travel the same path as reports**, and the **screen itself** judges each half by them. | Process health checks: they pass while a process is stuck or its input is cut. | A brief stall can switch screens needlessly |
| 3 | Two aircraft 45 NM apart can be in conflict 120 s later. | Every second, **one process per half** compares **predicted paths, solved exactly**. | Current distance only: no warning time. Testing the paths every 5 s: 24× the work, and can skip a brief conflict. Splitting the airspace across processes: pairs at the edges need extra coordination. | Straight-line prediction: late alerts in turns, false ones when a climb is about to level off |
| 4 | Aircraft cross borders between facilities, and the links between facilities can fail. | **Each region works alone**, tracking aircraft up to **50 NM beyond its border** from the reports themselves. | One national system: a network cut blinds facilities. Regions exchanging tracks: border conflicts are missed when the link is down. | Aircraft near a border are processed twice |
| 5 | Reports arrive late, repeated, or not at all. | Keep **one track per aircraft**, **predict it forward** while reports are missing, and **never remove it silently**. | Showing the latest report: at 600 kt, a 10 s old one is 1.7 NM off. Resending lost reports: the next one is fresher. | A predicted position can be wrong, so it's marked |
| 6 | Positions must reach screens in under 1 s, yet be kept for 24 h. | **The live path is a replayable stream (Kafka) plus memory**; databases are only filled from the stream. | Writing to a database that screens poll: a slow database would freeze the display. | A restarted process must rebuild its memory from the stream |

## 4. Constraints
Assumed numbers, with expected growth (drones, air taxis) already included.

- **Traffic:**
  - 20 regions, one facility each. 60k aircraft at peak (30k average); **9k in the busiest region**, including its 50 NM margin.
  - Sized for every aircraft reporting each second, each report heard by ~3 ground stations: **27k received reports/s** in the busiest region (9k/s without repeats).
  - ~200 controller workstations per facility, each showing up to 300 aircraft; ~20 FR4 queries/s.
- **Data:** ~150 B per report; ~60k flight plans/day; tracks kept 24 h, raw reports and alerts 90 days.
- **Fixed limits:**
  - Regulation: separation minima as in section 1; **on-premises only**, so no managed cloud services.
  - Each facility has two machine rooms with **separate power and network**. Ground stations send everything to both.

## 5. API
**Report positions (FR1)**
- gRPC `ReportPositions(stream {station_id, reports:[{aircraft_id // 24-bit transponder address, callsign, lat, lng, pressure_altitude_ft, vertical_rate_fpm, ground_speed_kt, heading_deg // direction over the ground, report_time // aircraft GPS time}]})`: one stream from each ground station to each half. A station sends **a message every second even if it hears no aircraft**.
- `PUT /report-intervals/{airspace_volume_id} {interval_s // 1–10} -> {interval_s, updated_at}`: 503 if the national primary is unreachable.

**Live display and alerts (FR2, FR3)**
- `WS /display/stream`: the workstation opens **one to each half**.
  - Client sends `{viewport, min_altitude_ft, max_altitude_ft}` on connect and when the view changes.
  - Server sends, every 250 ms: `{tracks:[{aircraft_id, callsign, lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg, status // active, coasting (predicted) or lost}], alerts:[{aircraft_ids // the pair, type // predicted or current, seconds_to_violation}], health:{tracks_as_of, alerts_as_of, stations_heard}}`

**Look up a flight (FR4)**
- `GET /aircraft/{aircraft_id} -> {track, flight_plan // null if none was filed}`
- `GET /aircraft/{aircraft_id}/track?from&to&cursor -> {points:[{time, lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg}], next_cursor}`

<details>
<summary>Search by callsign, reading intervals, paging, and access rules</summary>

- **Search:** `GET /flights?callsign=UAL123 -> {matches:[{aircraft_id, flight_id}]}`, **at most 20**.
- **Read intervals:** `GET /report-intervals -> {volumes:[{airspace_volume_id, interval_s}]}`, at most ~2,000. **The uplink team polls it** and passes the intervals on to aircraft.
- **Paging tracks:** **a cursor** (the last point's time), up to 5,000 points per page, since new points keep arriving and each page seeks straight to its start. `from` more than 24 h ago → **400**.
- **Access:** the facility's login supplies the caller's identity; only the **`supervisor`** role can change intervals.

</details>

## 6. Database Schema
Each half has its own copy of every store. Only `report_intervals` has a shared primary, and each half reads its own replica.

| Store / table | Fields |
|---|---|
| Kafka `position_reports` | aircraft_id (partition key), the report fields from section 5, station_id, received_at. Also carries heartbeats: ingest_instance_id, sent_at, stations_heard |
| Kafka `tracks` | aircraft_id (partition key), lat, lng, pressure_altitude_ft, vertical_rate_fpm, ground_speed_kt, heading_deg, status, callsign, flight_id, airspace_volume_id, report_time. Also carries the forwarded heartbeats |
| Kafka `alerts` (one partition, so a cycle's end record follows its alerts) | aircraft_ids (sorted pair), type, seconds_to_violation, cycle_time. Cycle end record: cycle_time, tracks_as_of (oldest heartbeat among the `tracks` partitions) |
| TimescaleDB `track_points` | aircraft_id + time (index), lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg, flight_id. Partitioned by hour, so old data is dropped, not deleted row by row |
| Postgres `flight_plans` | flight_id (PK), callsign (index), aircraft_id, aircraft_type, origin, destination, departure_time, assigned_altitude_ft, route |
| Postgres `airspace_volumes` | airspace_volume_id (PK), boundary (polygon), floor_ft, ceiling_ft, separation_nm (3 or 5) |
| Postgres `report_intervals` | airspace_volume_id (PK), interval_s, previous_interval_s, updated_by, updated_at |
| Object store `archive/{date}/{hour}/` | raw reports and alerts, Parquet |

## 7. High-Level Architecture
```mermaid
flowchart LR
  AC[Aircraft] --> GS[Ground stations<br/>other team]
  FP[Flight plan system<br/>other team]
  CFG[(National Postgres<br/>report_intervals primary)]
  subgraph HA["Half A (half B is an identical, independent copy)"]
    IN[Ingest<br/>validates reports,<br/>adds heartbeats] --> KR[(Kafka<br/>position_reports)]
    KR --> TR[Tracker<br/>one track per aircraft]
    TR --> KT[(Kafka tracks)]
    KT --> CD[Conflict Detector<br/>checks all pairs<br/>every second]
    CD --> KA[(Kafka alerts)]
    KT --> DS[Display Service<br/>pushes every 250 ms]
    KA --> DS
    KT --> HW[History Writer] --> TS[(TimescaleDB<br/>track_points, 24 h)]
    KR --> AR[Archiver]
    KA --> AR
    AR --> OS[(Object store<br/>90 days)]
    QS[Query Service<br/>flight lookups,<br/>intervals] --> TS
    KT --> QS
    QS --> PG[(Postgres<br/>plans, airspace,<br/>intervals replica)]
    PG --> TR
  end
  HB[Half B]
  GS --> IN
  GS --> HB
  FP --> QS
  QS -->|interval changes| CFG
  CFG -.->|replicates| PG
  DS -->|tracks, alerts, health| WS[Controller workstation<br/>picks a half for tracks,<br/>merges alerts from both]
  HB -->|tracks, alerts, health| WS
  WS --> QS
```

## 8. How Each Functional Requirement Works
**FR1 Report positions** (decisions 1, 2, 4)
1. **Send:** each ground station streams what it hears to **both halves** of every region it covers.
2. **Validate:** Ingest drops impossible reports and those outside the region's **50 NM margin**.
3. **Publish:** it writes the valid reports to the Kafka topic `position_reports`, keyed by aircraft, so **all copies of a report reach the same Tracker**.
4. **Heartbeat:** every 250 ms, Ingest also writes a heartbeat to **every partition**, with the **stations it heard from** in the last 2 s.

**Tracking** (feeds FR2–FR4; decision 5)
1. **Merge:** for each aircraft, the Tracker uses the **first copy** of each report and ignores any that isn't newer than the last one used.
2. **Smooth:** a Kalman filter (blends each new position with the predicted one) removes jitter and estimates velocity.
3. **Coast:** after **3 missed intervals**, the track is marked `coasting` and moves on at its last velocity. After **60 s** it's marked `lost`, and **stays on screen at its last reported position** until the controller dismisses it.
4. **Publish:** the track goes to `tracks` with its flight plan and airspace volume, and **heartbeats are passed on in order**, so a stuck Tracker holds them up too.

<details>
<summary>Edge cases: bad reports, interval changes, missing flight plans, landings</summary>

- **Impossible report:** altitude above 60,000 ft, speed above 1,000 kt, or `report_time` over 2 s ahead or 10 s behind. **Dropped and counted**; page if over 1% are dropped for 10 s, which may mean our own clock is wrong.
- **Interval change:** the new value reaches the halves' replicas and the uplink within seconds, but an aircraft may use the old one a little longer. For 5 min, the Tracker waits for **3 of the longer interval**.
- **Flight plan:** matched by callsign from an in-memory copy refreshed every 10 s. **No match, or Postgres down:** the aircraft is **still tracked and checked**, just without a plan.
- **Landing:** a track that goes silent at runway height at an airport is **removed without a `lost` mark**.

</details>

**FR2 Show live positions** (decisions 1, 2, 6)
1. **Hold:** each Display Service instance reads all of its half's `tracks` and `alerts` and keeps **the latest state in memory**.
2. **Push:** every 250 ms it sends each workstation the tracks in view that changed, all current alerts for aircraft in view, and **how fresh its data is** (`health`).
3. **Choose a half:** the workstation draws tracks from one half. It switches **within 1.5 s** if that half goes silent or its `tracks_as_of` is over 1 s old, or within 3 s if the other half **hears more stations**.
4. **Warn:** if neither half is fresh, **the workstation itself** shows "positions not updating".

Both halves already track every aircraft, so **switching copies no state**.

**FR3 Detect separation violations** (decisions 1, 3)
1. **Align:** every second, the Detector moves every `active` and `coasting` track to **the same instant**.
2. **Narrow down:** it puts each aircraft into every grid cell that its **next 120 s of flight** touches, and compares only aircraft that share a cell.
3. **Solve:** for each pair, it calculates when they are too close horizontally and when vertically. **If the two periods overlap** within 120 s, that's a conflict: `current` if it's happening now, otherwise `predicted`.
4. **Publish:** it writes every active alert to `alerts`, then **an end record with the age of the tracks it used**, which becomes `alerts_as_of`.
5. **Show:** the workstation shows an alert if **either half** reports it. If `alerts_as_of` is over **2.5 s** old on both halves, it shows "conflict alerts unavailable".

<details>
<summary>Edge cases: borders, flicker, failed checks, alerts from a failed half</summary>

- **Pairs across a border:** a region checks every pair with at least one aircraft inside it. Two 600 kt aircraft head-on close 40 NM in 120 s; with the 5 NM minimum that's 45 NM, **inside the 50 NM margin**.
- **Flicker:** an alert appears on the **first** cycle that finds it and clears after **3 cycles in a row** without it.
- **A check that errors** is **shown as an alert**, not skipped.
- **Alert from a half that then fails:** it stays until the other half has completed **3 cycles without it**.

</details>

**FR4 Look up a flight**
1. **Details:** the Query Service takes the latest track from memory (it reads `tracks` too) and the plan from `flight_plans`.
2. **History:** it reads `track_points` by aircraft and time. The History Writer fills that table from `tracks`, in **one batch per second**.
3. **On error**, the workstation **asks the other half**.

## 9. Deep Dive

### Component tech choices
The two halves, the single Detector, and keeping databases off the live path are decisions 1, 3 and 6. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: Kafka, Tracker, TimescaleDB, in-memory state, WebSocket</summary>

- **Stream: Kafka** (3 brokers per half), not UDP multicast. A restarted process can **replay what it missed**.
- **Tracker: our own service**, not Flink. Its state is **rebuilt from the last 60 s of reports**, so it doesn't need Flink's checkpoints.
- **Track history: TimescaleDB**, not Cassandra. One server per half is enough, and the team **already runs Postgres**.
- **Latest tracks: memory in each instance**, not Redis. It's ~9 MB (9k tracks × ~1 KB), and Redis would be **one more thing to fail**.
- **Push: WebSocket**, not SSE. The workstation also **sends its view** as the controller pans and zooms.

</details>

### Fault tolerance: alerting never stops silently (decisions 1, 2, 5)
The main risk is **a half that looks healthy but isn't**, for example because its input was cut. Heartbeats cross every step from Ingest to the screen, so a stall anywhere shows up as old data.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **One half loses its ground station feed.** Its processes and heartbeats still run. | Heartbeats count **stations heard**, so screens switch to the half that hears more. Page after 10 s. | Counting reports: they also drop on a quiet night. |
| **The same bad report crashes both halves**, since both receive it. | The Tracker handles **each report in isolation**: one that fails is set aside and counted, and the rest continue. Page on the first one. | Restart and retry: it crashes again on the same report. |
| **Tracker or Detector crash.** | **The other half covers** while the process restarts and replays the last 60 s of its input (~10 s). Page when `alerts_as_of` is over 30 s old. | A standby of each in every half: the other half already does this. |
| **A ground station fails.** | Most aircraft are heard by ~3 stations. The rest **coast, then show as `lost`**. Page when a station is silent for 10 s. | Hiding silent aircraft: they're still in the air. |

With one half down there is no backup, so that **pages after 30 s**.

### Correctness: no missed pair (decisions 3, 5)
The main risk is **an aircraft that doesn't fly straight**. Predictions are redone every second, so a turn or climb is picked up as soon as the track shows it, but with **less than 120 s of warning**. We accept that.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **The grid skips a pair.** | Each path is widened on every side by **half the largest minimum** (2.5 NM and 500 ft), so two aircraft that could get too close always share a cell. A pair under different minima uses **the larger one**. | Half of each aircraft's own minimum: 1.5 + 2.5 = 4 NM, which misses pairs 4–5 NM apart where the two rules meet. |
| **Reports have different ages.** | Positions are aligned using **`report_time` from the aircraft's GPS**. | Time received: delays differ between stations. |
| **False alerts when a climb levels off.** | Accepted: **a false alert is safer than a missed one**. Track the rate, since too many teach controllers to ignore them. | Assuming aircraft stop at their assigned altitude: misses the ones that don't. |

### Availability: 99.999% for display and alerting (decisions 1, 4)
The main risk is **one cause taking down both halves**. If each half is up 99.9% of the time and they fail independently, both are down only ~30 s a year, so shared causes decide the result:
- **One half at a time:** software releases and airspace data go to one half and **run there for 24 h** before the other.
- **Nothing shared on the live path:** if the national primary is down, only **interval changes** stop.
- **Assumed:** the ground stations keep feeding both halves. If they feed neither, screens show "positions not updating".

### Performance
The live path (decision 6) meets the 1 s target. Two more things are needed:
- **Alerts in 2 s:** waiting for the next cycle can take 1 s, so the checks must be fast: **the grid** cuts the pairs to compare (see Scalability).
- **Track history in 1 s:** we store **one merged track per aircraft**, indexed by aircraft and time, not each station's copy.

### Scalability (decisions 3, 4)
Each region carries only its own load, so the busiest one sets the size.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **The Detector is a single process:** 9k aircraft make ~40M pairs per second. | **The grid** leaves ~140k (assuming ~30 nearby aircraft each), under one core. If everyone crowds together and the grid doesn't help, all 40M still take ~2 s of CPU (~50 ns each, estimated), so **8 cores finish within the cycle**. Warn when a cycle takes over 500 ms. | Always checking all pairs: simpler, but uses up the time left for the 2 s target. |
| **Track history:** 9k rows/s, ~47 GB a day. | Batched inserts; **whole hours are dropped** after 24 h, so one server holds it. | Keeping 90 days there: ~4 TB for rare investigations, which can use the archive. |

The rest scales out: Ingest and Tracker by Kafka partition (~4 MB/s of reports), and the Display and Query Services by adding instances (display traffic is only ~6 MB/s per half). The archive holds at most ~32 TB per half.
