# Real-time Air Traffic Control Design Doc

## 1. Functional Requirements
- **FR1** Aircraft **report their position** (latitude, longitude, altitude, speed, heading) at a **configurable interval**, 1–10 s, set per airspace zone.
- **FR2** Controller screens **show the live position** of all tracked aircraft.
- **FR3** The system **detects separation violations in 3D**, both current and predicted up to **120 s ahead**, and **alerts controllers**.
- **FR4** Controllers **look up a flight's details** and its **track over the last 24 h**.
- **Assumption:** two aircraft violate separation when they are closer than 3 nautical miles (NM) near airports, or 5 NM elsewhere, horizontally **and** 1,000 ft vertically.
- **Out of scope:** more than one facility, ground stations and sending settings to aircraft (another team), filing flight plans, spoofed reports, aircraft on the ground, advice on resolving conflicts, long-term track storage, own user/auth.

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
| 2 | Screens and alerts can't wait for a database, or for each other. | **Display, conflict checks and storage are separate Kafka consumers.** The first two keep all live positions **in memory**, so **the database is off the live path**. | One service for display and checks: a stuck check would freeze the screens. Polling a database: if it slows down, so do the alerts. Positions in Redis: 500 aircraft fit in one process, and Redis is one more thing to fail. | Two services track the same positions, with shared code |
| 3 | A broken pipeline looks just like a quiet sky. | **Heartbeats travel the same path as reports**, and **the screen itself** warns when they get old. | Watching Kafka consumer lag: it stays at 0 when reports stop arriving. | A brief stall shows a warning |
| 4 | Connections and servers fail mid-stream. | **Every connection starts with a full snapshot**, and **two instances** of each live service hold the full picture. | Replaying missed messages: needs sequence numbers, to deliver positions that are already old. | A few seconds without updates while a screen reconnects |

## 4. Constraints
Assumed numbers for one facility, with expected growth already included.

- **Traffic:** **500 aircraft** at peak, up to 500 reports/s. Each may be heard by ~3 ground stations, so ~1,500 received/s. **30 screens**; FR4 lookups ~5/s.
- **Data:** ~150 B per report; ~5k flight plans/day; tracks kept 24 h.
- **Fixed limits:** the separation distances in section 1 are set by the regulator.

## 5. API
`position` below means `{lat, lng, altitude, speed, heading, report_time // set by the aircraft}`.

**Report positions (FR1)**
- gRPC `ReportPositions(stream {station_id, reports:[{aircraft_id, flight_number // e.g. UAL123, position}]})`: one stream per ground station, with **a message every second even if it hears no aircraft**.
- `PUT /zones/{zone_id}/report-interval {interval_s // 1–10} -> {interval_s}`

**Live positions and alerts (FR2, FR3)**
- `GET /airspace/stream -> text/event-stream`: first a `snapshot`, then an `update` every 250 ms with the aircraft that changed. Both contain:
  - `aircraft:[{aircraft_id, flight_number, position, status // active, estimated (reports are missing) or lost}]`
  - `alerts:[{aircraft_ids // the pair, type // predicted or current, seconds_to_violation}]`: always **all active ones**
  - `health:{positions_as_of // newest heartbeat, alerts_as_of // data time of the last completed check, silent_stations}`

**Look up a flight (FR4)**
- `GET /aircraft/{aircraft_id} -> {last_position, flight_plan // null if none was filed}`
- `GET /aircraft/{aircraft_id}/track?from&to&cursor -> {positions, next_cursor}`

<details>
<summary>Reading intervals, past alerts, paging, and access rules</summary>

- **Read intervals:** `GET /zones -> {zones:[{zone_id, interval_s}]}`, at most ~100. **The ground station team polls it** and passes the intervals on to aircraft.
- **Past alerts:** `GET /alerts?from&to&cursor -> {alerts, next_cursor}`, 100 per page.
- **Paging:** **a cursor** (the last item's time), since new rows keep arriving. Tracks return up to 5,000 positions per page.
- **Access:** the facility's login supplies the caller's identity; only a **supervisor** can change intervals.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| Kafka `position_reports` (one partition, so reports and heartbeats stay in order; ~225 KB/s is far below its limit) | aircraft_id, flight_number, position, station_id. Heartbeats: station_id, heard_at |
| Kafka `conflict_checks` (one message per check, even if it finds nothing) | detector_id, data_as_of (newest heartbeat the check had seen), alerts: [aircraft_ids, type, seconds_to_violation] |
| Postgres `track_points` (TimescaleDB extension, partitioned by hour) | aircraft_id + report_time (PK), lat, lng, altitude, speed, heading |
| Postgres `flight_plans` | flight_id (PK), flight_number + departure_time (index), aircraft_type, origin, destination |
| Postgres `zones` | zone_id (PK), boundary, min_separation_nm (3 or 5), interval_s |
| Postgres `conflict_alerts` | alert_id (PK), aircraft_id_a, aircraft_id_b, type (predicted or current), detected_at (index), resolved_at |

## 7. High-Level Architecture
```mermaid
flowchart TB
  GS(["<b>Ground stations</b><br/>external, relay aircraft reports"])
  IN["<b>Ingest Service</b><br/>validates reports"]
  K[("<b>Kafka</b><br/>position reports")]
  DS["<b>Display Service</b><br/>pushes live positions<br/>and alerts"]
  CD["<b>Conflict Detector</b><br/>checks all pairs"]
  KA[("<b>Kafka</b><br/>conflict checks")]
  AW["<b>Alert Writer</b><br/>stores alerts"]
  CL(["<b>Client</b>"])
  HW["<b>History Writer</b><br/>stores tracks"]
  PG[("<b>Postgres</b><br/>tracks, plans,<br/>zones, alerts")]
  FS["<b>Flight Service</b><br/>lookups, report intervals"]
  FP(["<b>Flight plan system</b><br/>external"])

  GS --> IN --> K
  K --> DS --> CL
  K --> CD --> KA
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
  class IN,DS,CD,HW,AW,FS service
  class K,KA,PG store
```
Green: client. Blue: our services. Yellow: stores. Gray: external systems, owned by other teams.

## 8. How Each Functional Requirement Works
**FR1 Report positions** (decision 3)
1. **Receive:** ground stations stream reports to the Ingest Service, which drops invalid ones, including any with a `report_time` over 2 s ahead or 10 s behind.
2. **Publish:** it writes the rest to Kafka, plus **a heartbeat for each station message**, even an empty one.
3. **Configure:** a supervisor's `PUT` updates the interval in `zones`, and the ground station team passes it on to aircraft.

**FR2 Show live positions** (decisions 2, 3, 4)
1. **Update:** both Display Service instances read **all** reports and keep **the newest per aircraft**, by `report_time`.
2. **Push:** a screen connects to either one and gets **a full snapshot, then changes** every 250 ms.
3. **Estimate:** after 3 missed intervals, the position is **estimated from the last course**. After 60 s, the aircraft is marked `lost` but **stays on screen** for 10 min.
4. **Warn:** if positions or alerts are **over 4 s old**, or nothing arrives for 4 s, the screen shows a warning and **tries the other Display Service instance**.

**FR3 Detect separation violations** (decisions 1, 2)
1. **Align:** both Conflict Detector instances also read all reports. Every second, each moves all aircraft that aren't `lost` to **the same instant**, using speed, heading and recent climb rate.
2. **Solve:** for **every pair**, it calculates when they will be too close horizontally and when vertically. **If the two periods overlap** within 120 s, that's a conflict.
3. **Publish:** it writes the result to Kafka `conflict_checks`, **even if it found nothing**, so a stopped detector is noticed.
4. **Alert:** the Display Service pushes every conflict that **either detector** reports to **all screens**. Separately, the Alert Writer saves it to `conflict_alerts`.

<details>
<summary>Edge cases: backlogs, restarts, flicker, duplicate alerts, a stopped detector, zone data</summary>

- **Backlog after a network stall:** ground stations send **only each aircraft's latest report**.
- **Restart:** a Display Service or Conflict Detector instance **replays the last 10 min** of reports before it starts work, so `lost` aircraft are still there.
- **Flicker:** an alert appears on the first check that finds it and clears after **3 checks in a row** without it.
- **Saving once:** both detectors report the same conflict, so the Alert Writer keeps **one open row per pair** and closes it when neither reports it.
- **One detector stops:** its last result is **ignored after 4 s**, so its old alerts don't stay on screen.
- **Zones** are cached in memory. If Postgres is down at startup, a detector uses **5 NM everywhere**, the safer value.

</details>

**FR4 Look up a flight**
1. **Store:** every second, the History Writer copies new reports from Kafka to `track_points`, **skipping repeats**.
2. **Read:** the Flight Service gets the track by aircraft and time, and the flight plan by flight number and departure time.

## 9. Deep Dive

### Component tech choices
Separate consumers, in-memory positions and keeping the database off the live path are decision 2. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: Kafka, TimescaleDB, SSE, gRPC</summary>

- **Stream: Kafka**, not direct calls from the Ingest Service. Each consumer reads **at its own pace** and can **replay what it missed**.
- **Tracks: TimescaleDB**, not Cassandra. It's a Postgres extension, so there's **one database to run**, and dropping old hours is cheap.
- **Push: SSE**, not WebSocket. Every screen gets the same data, so traffic is **one-way**.
- **Reports: gRPC**, not WebSocket. Both ends are servers owned by different teams, and gRPC gives them **a typed contract**.

</details>

### Correctness: no missed conflict (decision 1)
The main risk is **an aircraft that doesn't fly straight**. Predictions are redone every second, so a turn is picked up as soon as reports show it, but with **less than 120 s of warning**. We accept that.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Positions have different ages:** at 600 knots, a 10 s old one is 1.7 NM off. | **Move all aircraft to the same instant** first, using the aircraft's `report_time`. | Comparing positions as received: the error is over half the 3 NM limit. |
| **A conflict is brief**, such as two aircraft crossing. | **Solve for the exact times** they are too close. | Testing the paths every few seconds: can step over it. |
| **The two aircraft are in zones with different distances.** | Use **the larger one**. | The smaller: alerts too late. |
| **False alerts when a climb levels off.** | Accepted: **a false alert is safer than a missed one**. Track the rate, since too many teach controllers to ignore them. | Assuming aircraft level off as planned: misses the ones that don't. |

### Fault tolerance: no silent failure (decisions 2, 3, 4)
The main risk is **a screen that looks normal but is out of date**. Heartbeats cover every step from ground station to screen, so a stop anywhere triggers the warning in FR2 step 4.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **A Display Service instance crashes or hangs.** | Its screens **reconnect to the other instance**, which already has everything in memory. (If an Ingest Service instance fails, ground stations reconnect the same way.) Page when an instance is down for 30 s. | A standby that loads state on failover: a longer gap. |
| **A Conflict Detector instance crashes or hangs.** | **The other one's alerts still arrive**, and positions aren't affected. If both stop, screens keep showing positions and warn that alerts are old. | One detector with failover: no alerts until it takes over. |
| **The same bad report crashes every consumer**, since all read it. | **Each report is handled in isolation**: one that fails is skipped and counted. Page on the first. | Restart and retry: it crashes on the same report again. |
| **One ground station goes silent.** | Screens list it in **`silent_stations`**. Aircraft no other station hears show as `estimated`, then `lost`. Page after 10 s. | Hiding silent aircraft: they're still in the air. |
| **Postgres is down.** | **Positions and alerts continue**; lookups and interval changes fail. Afterwards, the History Writer and Alert Writer **catch up from Kafka**. Warn when either is over 5 min behind. | Saving an alert before showing it: no database, no alerts. |

**Assumed:** Kafka (3 brokers) stays up. If it doesn't, screens show the warning and controllers fall back to manual procedures.

### Performance
The in-memory live path (decision 2) meets the 1 s and 2 s targets. Tracks come from **one index range scan**, by aircraft and time.

### Scalability
One facility is small, so nothing needs sharding:
- **Conflict checks:** 500 aircraft make ~125k pairs, **~6 ms per second** of one core (~50 ns per pair, estimated).
- **Screens:** 30 × 500 updates/s × ~100 B is ~1.5 MB/s.
- **Tracks:** up to 43M rows, ~4 GB, for 24 h.

**If requirements grow:** for several thousand aircraft, first skip pairs too far apart to meet within 120 s. For more facilities, run **one copy of the system per facility**, each also tracking aircraft just outside its border. For ~99.999% availability, run **two fully separate copies** and show alerts from both.
