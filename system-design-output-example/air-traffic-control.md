# Real-time Air Traffic Control Design Doc

## 1. Functional Requirements
- **FR1** Aircraft **report their position** (latitude, longitude, altitude, speed, heading) at a **configurable interval**, 1–10 s, set per airspace volume (a block of airspace with its own rules).
- **FR2** Controller screens **show the live position** of all tracked aircraft.
- **FR3** The system **detects separation violations in 3D**, both current and predicted up to **120 s ahead**, and **alerts controllers**.
- **FR4** Controllers **look up a flight's details** and its **track over the last 24 h**.
- **Assumption:** two aircraft violate separation when they are closer than 3 NM (near airports) or 5 NM (elsewhere) horizontally **and** 1,000 ft vertically.
- **Out of scope:** more than one facility, ground stations and the uplink to aircraft (other teams), filing flight plans, spoofed reports, aircraft on the ground, advice on resolving conflicts, long-term track storage, own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Live positions and alerts (FR2, FR3): AP**; an old position marked as old beats a blank screen. **Lookups (FR4): AP**, eventual. **Interval changes (FR1): CP**: if the database primary is unreachable, the change fails and the current interval stays in force, which is safe. |
| **Performance** | Report received → on screen: p99 **< 1 s**. Alert on screen: p99 **< 2 s** after the report that reveals the conflict. Flight details: p95 < 300 ms. Track: p95 < 1 s per page. |

**Picked**
| Requirement | Target |
|---|---|
| **Correctness** | **No missed conflict**: every two tracked aircraft whose current courses break separation within 120 s are alerted. |
| **Fault tolerance** | **No silent failure**: if positions or alerts stop updating, screens say so **within 5 s**. One failed server doesn't stop either for longer than that. |

**Not prioritized:** availability (covered under fault tolerance), durability (the next report replaces a lost one), audit (alerts are saved, nothing more is required), security (closed network), fairness (every screen gets the same data), low cost (a handful of servers).

## 3. Key Decisions
The rest of the doc shows how these work. Folded blocks hold edge cases and routine choices.

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | Controllers need a conflict **before** it happens. | Every second, **compare the predicted paths of all pairs**, 120 s ahead. | Searching for aircraft within 3 NM: by then, separation is already lost. | Paths are assumed straight: late alerts in turns, false ones when a climb is about to level off |
| 2 | Screens and alerts can't wait for a database. | **One service holds all live positions in memory**, checks conflicts and feeds the screens. It reads from Kafka; **the database is off the live path**. | Polling a database: if it slows down, so do the alerts. Positions in Redis: 500 aircraft fit in one process, and Redis is one more thing to fail. | Every instance handles all aircraft |
| 3 | A broken pipeline looks just like a quiet sky. | **Heartbeats travel the same path as reports**, and **the screen itself** warns when they get old. | Watching Kafka consumer lag: it stays at 0 when reports stop arriving. | A brief stall shows a warning |
| 4 | Connections and servers fail mid-stream. | **Every connection starts with a full snapshot**, and **two instances** each hold the full picture. | Replaying missed messages: needs sequence numbers, to deliver positions that are already old. | A few seconds without updates while a screen reconnects |

## 4. Constraints
Assumed numbers for one facility, with expected growth already included.

- **Traffic:** **500 aircraft** at peak, up to 500 reports/s. Each may be heard by ~3 ground stations, so ~1,500 received/s. **30 screens**; FR4 lookups ~5/s.
- **Data:** ~150 B per report; ~5k flight plans/day; tracks kept 24 h.
- **Fixed limits:** the separation minima in section 1 are set by the regulator.

## 5. API
**Report positions (FR1)**
- gRPC `ReportPositions(stream {station_id, reports:[{aircraft_id // transponder address, callsign, lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg // direction over the ground, report_time // aircraft GPS time}]})`: one stream per ground station, with **a message every second even if it hears no aircraft**.
- `PUT /airspace-volumes/{airspace_volume_id}/report-interval {interval_s // 1–10} -> {interval_s}`

**Live positions and alerts (FR2, FR3)**
- `GET /airspace/stream -> text/event-stream`: first a `snapshot`, then an `update` every 250 ms with the aircraft that changed. Both contain:
  - `aircraft:[{aircraft_id, callsign, lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg, status // active, coasting (position is predicted) or lost}]`
  - `alerts:[{aircraft_ids // the pair, type // predicted or current, seconds_to_violation}]`: always **all active ones**
  - `health:{positions_as_of, alerts_as_of, silent_stations}`

**Look up a flight (FR4)**
- `GET /aircraft/{aircraft_id} -> {last_position, flight_plan // null if none was filed}`
- `GET /aircraft/{aircraft_id}/track?from&to&cursor -> {points:[{report_time, lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg}], next_cursor}`

<details>
<summary>Reading intervals, past alerts, paging, and access rules</summary>

- **Read intervals:** `GET /airspace-volumes -> {volumes:[{airspace_volume_id, interval_s}]}`, at most ~100. **The uplink team polls it** and passes the intervals on to aircraft.
- **Past alerts:** `GET /alerts?from&to&cursor -> {alerts, next_cursor}`, 100 per page.
- **Paging:** **a cursor** (the last item's time), since new rows keep arriving. Tracks return up to 5,000 points per page.
- **Access:** the facility's login supplies the caller's identity; only a **supervisor** can change intervals.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `position_reports` (one partition, so reports and heartbeats stay in order; ~225 KB/s is far below its limit) | aircraft_id, callsign, lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg, report_time, station_id. Heartbeats: station_id, heard_at |
| Postgres `track_points` (TimescaleDB extension, partitioned by hour) | aircraft_id + report_time (PK), lat, lng, pressure_altitude_ft, ground_speed_kt, heading_deg |
| Postgres `flight_plans` | flight_id (PK), callsign + departure_time (index), aircraft_type, origin, destination, route |
| Postgres `airspace_volumes` | airspace_volume_id (PK), boundary (polygon), floor_ft, ceiling_ft, separation_nm (3 or 5), interval_s |
| Postgres `conflict_alerts` | alert_id (PK), aircraft_id_a, aircraft_id_b, detected_at (index), separation_lost_at (null if it never was), resolved_at |

## 7. High-Level Architecture
```mermaid
flowchart LR
  AC[Aircraft] --> GS[Ground stations<br/>other team]
  GS -->|gRPC| IN[Ingest, 2 instances<br/>validates reports,<br/>adds heartbeats]
  IN --> K[(Kafka<br/>position_reports)]
  K --> AS[Airspace Service, 2 instances<br/>live positions in memory,<br/>conflict checks every second]
  AS -->|SSE: snapshot, then updates| SC[Controller screens]
  K --> HW[History Writer]
  HW --> PG[(Postgres + TimescaleDB<br/>tracks, plans, airspace, alerts)]
  AS -.->|saves alerts in the background| PG
  FP[Flight plan system<br/>other team] --> FS[Flight Service<br/>lookups, intervals]
  FS --> PG
  SC --> FS
```

## 8. How Each Functional Requirement Works
**FR1 Report positions** (decision 3)
1. **Send:** ground stations stream the reports they hear to Ingest.
2. **Validate:** Ingest drops impossible values and any `report_time` over **2 s ahead or 10 s behind**.
3. **Publish:** it writes valid reports to Kafka, plus **a heartbeat for each station message**, even an empty one.
4. **Change the interval:** a supervisor's `PUT` updates `airspace_volumes`, and the uplink team passes it on to aircraft.

**FR2 Show live positions** (decisions 2, 3, 4)
1. **Update:** each Airspace Service instance reads **all** reports and keeps the latest per aircraft, ignoring any whose **`report_time` isn't newer**. That handles both repeats and late arrivals.
2. **Coast:** after **3 missed intervals**, an aircraft is marked `coasting` and moved along its last course. After 60 s it's marked `lost`, and **stays on screen for 10 min** at its last reported position.
3. **Push:** a screen connects to either instance and gets **a full snapshot, then changes** every 250 ms. It receives all aircraft, so panning and zooming need no server call.
4. **Warn:** the screen shows "not updating" and **reconnects to the other instance** (it knows both addresses) when `positions_as_of` (the newest heartbeat) or `alerts_as_of` is **over 4 s old**, or nothing arrives for 4 s.

<details>
<summary>Edge cases: backlogs, unknown aircraft, landings, restarts</summary>

- **Backlog after a network stall:** ground stations send **only each aircraft's latest report**, so old ones don't delay new ones.
- **No flight plan:** the aircraft is **still tracked and checked**, since live positions are keyed by `aircraft_id`, not by flight.
- **Landing:** an aircraft that goes silent at runway height at an airport is **removed without a `lost` mark**.
- **Instance restart:** it **replays the last 10 min** of Kafka before accepting screens, so `lost` aircraft are still there.

</details>

**FR3 Detect separation violations** (decision 1)
1. **Align:** every second, each Airspace Service instance moves all `active` and `coasting` aircraft to **the same instant**, using speed, heading, and the climb rate over the last ~10 s.
2. **Solve:** for **every pair**, it calculates when they are too close horizontally and when vertically. **If the two periods overlap** within 120 s, that's a conflict: `current` if it's happening now, otherwise `predicted`.
3. **Alert:** the next push carries it to **every screen**. `alerts_as_of` is the age of the positions used in **the last completed check**, so a stuck check shows up too.
4. **Save:** the alert is written to `conflict_alerts` **in the background**, so a database problem never delays it.

<details>
<summary>Edge cases: flicker, saving once, airspace data</summary>

- **Flicker:** an alert appears on the **first** check that finds it and clears after **3 checks in a row** without it.
- **Saving once:** both instances find the same conflict, but **only the one holding a Postgres lock saves it**. If it fails, the other takes the lock and saves the alerts that are active then.
- **Airspace data** is kept in memory and refreshed every 10 s. An instance that starts while Postgres is down uses **5 NM everywhere**, the safer value.

</details>

**FR4 Look up a flight**
1. **Store:** the History Writer copies reports from Kafka to `track_points` in **one batch per second**; a repeated report has the same key and is skipped.
2. **Details:** the Flight Service returns the aircraft's last point and the flight plan that matches its callsign and time.
3. **Track:** it reads `track_points` by aircraft and time.

## 9. Deep Dive

### Component tech choices
In-memory positions and keeping the database off the live path are decision 2. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: Kafka, TimescaleDB, SSE, gRPC</summary>

- **Stream: Kafka**, not direct calls from Ingest. A restarted instance can **replay what it missed**, and a slow History Writer doesn't hold up the screens.
- **Tracks: TimescaleDB**, not Cassandra. It's a Postgres extension, so there's **one database to run**, and dropping old hours is cheap.
- **Push: SSE**, not WebSocket. Every screen gets the same data, so traffic is **one-way**.
- **Reports: gRPC**, not WebSocket. Both ends are servers owned by different teams, and gRPC gives them **a typed contract**.

</details>

### Correctness: no missed conflict (decision 1)
The main risk is **an aircraft that doesn't fly straight**. Predictions are redone every second, so a turn is picked up as soon as reports show it, but with **less than 120 s of warning**. We accept that.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Positions have different ages:** at 600 kt, a 10 s old one is 1.7 NM off. | **Move all aircraft to the same instant** first, using the aircraft's `report_time`. | Comparing positions as received: the error is over half the 3 NM minimum. |
| **A conflict is brief**, such as two aircraft crossing. | **Solve for the exact times** they are too close. | Testing the paths every few seconds: can step over it. |
| **The two aircraft are under different minima.** | Use **the larger one**. | The smaller: alerts too late. |
| **False alerts when a climb levels off.** | Accepted: **a false alert is safer than a missed one**. Track the rate, since too many teach controllers to ignore them. | Assuming aircraft level off as planned: misses the ones that don't. |

### Fault tolerance: no silent failure (decisions 3, 4)
The main risk is **a screen that looks normal but is out of date**. Heartbeats cover every step from ground station to screen, so a stop anywhere triggers the warning in FR2 step 4.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **An Airspace Service instance crashes or hangs.** | Its screens **reconnect to the other instance**, which already has everything in memory. (If an Ingest instance fails, ground stations reconnect the same way.) Page when an instance is down for 30 s. | A standby that loads state on failover: a longer gap. |
| **The same bad report crashes both instances**, since both read it. | **Each report is handled in isolation**: one that fails is skipped and counted. Page on the first. | Restart and retry: it crashes on the same report again. |
| **One ground station goes silent.** | Screens list it in **`silent_stations`**. Aircraft no other station hears coast, then show as `lost`. Page after 10 s. | Hiding silent aircraft: they're still in the air. |
| **Postgres is down.** | **Positions and alerts continue**; lookups and interval changes fail. Afterwards, the History Writer catches up from Kafka, and alerts held in memory are saved. Warn when it's over 5 min behind. | Saving an alert before showing it: no database, no alerts. |

**Assumed:** Kafka (3 brokers) stays up. If it doesn't, screens show the warning and controllers fall back to manual procedures.

### Performance
The in-memory live path (decision 2) meets the 1 s and 2 s targets. Tracks come from **one index range scan**, by aircraft and time.

### Scalability
One facility is small, so nothing needs sharding:
- **Conflict checks:** 500 aircraft make ~125k pairs, **~6 ms per second** of one core (~50 ns per pair, estimated).
- **Screens:** 30 × 500 updates/s × ~100 B is ~1.5 MB/s.
- **Tracks:** up to 43M rows, ~4 GB, for 24 h.

**If requirements grow:** for several thousand aircraft, first skip pairs too far apart to meet within 120 s. For more facilities, run **one copy of the system per facility**, each also tracking aircraft just outside its border. For ~99.999% availability, run **two fully separate copies** and show alerts from both.
