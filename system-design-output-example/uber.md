# Ride-Hailing (Uber) Design Doc

## 1. Functional Requirements
- **FR1** A rider enters a **pickup and a destination** and gets a **fare estimate**, **honored for 5 min**.
- **FR2** The rider **requests a ride at that fare**.
- **FR3** The system **matches the ride with a nearby, available driver**, or tells the rider **no driver was found within 2 min**.
- **FR4** The driver **accepts or declines** the offer **within 10 s**, then **navigates** to the pickup and the drop-off, marking arrived, started and completed.
- **Assumption:** driver apps send their location **every 4 s** while online.
- **Assumption:** markets (metro areas) and their boundaries are **hard-coded config** that our services load at start.
- **Assumption:** **one fixed rate** (base, per km, per minute) for every ride, **hard-coded in the Ride Service**: no surge, and no difference by car type.
- **Assumption:** the driver app navigates with a maps SDK, from the coordinates we send.
- **Out of scope:** payments, surge pricing, car types, ratings, shared and scheduled rides, ride history, driver onboarding, cancellation fees, own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Assigning drivers and changing ride status (FR2–FR4): CP**: during a partition, requests and accepts fail and apps retry, rather than give a driver two riders. **The rider's view of status, driver locations, fare estimates: AP.** |
| **Performance** | Fare estimate p95 < 1 s; request, accept, decline p95 < 500 ms. **Nearby-driver search p95 < 300 ms.** **First offer on the driver's phone p95 < 2 s** after the request, under normal load (a free driver nearby). **Ride milestones reach both apps p95 < 1 s.** Driver location on the rider's map within 8 s, latest only. |

**Picked**
| Requirement | Target |
|---|---|
| **Correctness** | **No double booking**: at most one open offer and one active ride per driver, one driver per ride. **The fare is the quoted fare.** **No stuck request**: every request ends matched or "no driver" within 2 min; a failed service instance, Redis shard or lost notification delays matching by ≤ 10 s, a Postgres failover by ~30 s. |
| **Availability** | **99.95%** of requests to the ride request and active-ride APIs succeed (~22 min of failures a month). |
| **Durability** | **No acknowledged assignment or completed ride is lost** (RPO 0, 99.99% durable). Driver locations need none: they're resent every 4 s. |

**Not prioritized:** audit (ride history is out of scope), security (auth at the gateway; no payment data), fairness (nearest driver first), low cost (no unusual spend).

## 3. Constraints
Assumed numbers for one country at Uber's size, with expected growth already included.

- **Traffic:** **1M drivers online** at peak, pinging every 4 s: **250k pings/s**. 20M rides/day: ~230/s average, **~460/s peak**; ~2.3k fare estimates/s at peak. At peak ~600k rides are under way and ~200k riders wait for a driver or a pickup. The busiest market has ~11%: ~50 ride requests/s, ~27k pings/s, ~65k rides under way. **Bursts:** up to **~100k requests/s from one area** (a stadium letting out): ~1k ride requests/s, ~30k polls/s, the rest fare estimates.
- **Data:** ~1 KB per ride, kept 90 days here (~1.8B rows), then exported to the data warehouse (another team).
- **Fixed limits:** routes and travel times come from the **Maps Service** (another team), p99 300 ms, 99.99% available, and it absorbs our bursts.

## 4. Key Decisions
| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | Many requests compete for the same nearby drivers; no driver may get two rides. | **Postgres alone decides who gets which driver**: **partial unique indexes** allow one open offer and one active ride per driver, and an accept is a **conditional `UPDATE`**. Offers go to **one driver at a time**. | A Redis lock per driver: lost on failover, so Postgres must check anyway. Offering several drivers at once: the losers see "taken". | Every offer and accept writes the Postgres primary. A decline or timeout costs the rider up to 10 s. |
| 2 | Find nearby available drivers among **250k location pings/s**. | **Driver locations live only in Redis**, available drivers in a geo set **per market**, **rebuilt by pings within 4 s**. | Postgres/PostGIS: 250k row updates/s to disk for data stale in 4 s. Our own quadtree service: more to build and run. | While a Redis shard fails over (**~6–8 s**), its markets can't match |
| 3 | Matching takes up to 2 min of offers and timeouts, and must survive crashes. | **The `rides` row is the matching queue**, and **each step is one short transaction**: a worker locks a due ride with **`FOR UPDATE SKIP LOCKED`**, searches Redis, records the offer and commits. | SQS or Kafka: a second write after the insert, which can be lost in between. A lease: a stalled worker can write after it runs out, so every write needs a fencing check. | A Redis call inside the transaction (100 ms timeout); a slow step, such as ranking by Maps ETA, would need a lease. One primary carries matching (~5× headroom at peak, ~2× in a burst). |
| 4 | Offers and status changes must reach the apps, and the rider must see the driver approach. | **Apps use plain HTTP**: drivers **POST their location**, **offers and status changes go out as push notifications** (APNs/FCM), and the **rider app polls the ride** every 4 s until the trip starts. | WebSockets: ~1.5M held connections, with each message routed to the server holding it, for a few messages per ride. Offers in the location response: up to 4 s late. | **A lost offer costs the rider 10 s**; a lost status change waits for the next poll. |
| 5 | The rider must get the fare they were quoted. | **A signed quote token** carries the fare; requests use its fare, never one recomputed or sent by the client. | Storing quotes: a write per estimate, for nothing the signature doesn't give. Recomputing at request time: travel time may have changed. | A quote can't be revoked: a new rate applies after old quotes expire (5 min) |

## 5. API
`location` below means `{lat, lng}`.

**Fare estimate (FR1)**
- `POST /fare-estimates {pickup: location, dropoff: location} -> {fare, currency, quote_token // signed, valid 5 min}`

**Request a ride and follow it (FR2, FR3)**
- `POST /rides {quote_token} -> {ride_id, status // matching}`: the **same `quote_token` returns the same ride**, so retries are safe; a rider who already has a ride matching or under way gets **409** with its `ride_id`.
- `GET /rides/{ride_id} -> {status, driver // name, vehicle, location; null until matched}`: **polled every 4 s** until the trip starts.

**Driver location (FR3)**
- `POST /drivers/me/location {location, available // online and not on a ride} -> 204`, every 4 s.

**Respond and drive (FR4)**
- Push notification `ride_offer {ride_id, pickup, dropoff, fare, expires_at}`.
- `POST /rides/{ride_id}/accept -> {pickup, dropoff, rider}`: **409** if the offer expired, is someone else's, or the driver already has a ride.
- `POST /rides/{ride_id}/decline -> 204`
- `POST /rides/{ride_id}/status {status // arrived, in_progress, completed} -> 204`: **409** unless it follows the current status.

<details>
<summary>Missed offers, cancel, and access rules</summary>

- **Missed offers:** `GET /drivers/me/offer -> {offer // null if none}`, called when the driver app opens.
- **Cancel:** `POST /rides/{ride_id}/cancel -> 204`, by the rider before `in_progress`; the driver is **notified** and goes back to available.
- **Access:** the gateway validates the token; **drivers act only on rides offered or assigned to them**, riders only on their own.

</details>

## 6. Database Schema
"Active" below means accepted, arrived or in_progress. "Unique while …" is a **partial unique index**: it covers only rows in those statuses, so finished and cancelled rides never conflict.

| Store / table | Fields |
|---|---|
| Postgres `rides` | ride_id (PK), quote_id (unique), rider_id (unique while matching or active), market_id, pickup, dropoff, fare, status (matching, accepted, arrived, in_progress, completed, cancelled, no_driver), offered_driver_id (**unique while matching**), offer_expires_at, declined_driver_ids, next_check_at (index while matching), driver_id (**unique while active**), created_at |
| Redis `available_drivers:{market_id}` (geo set) | driver_id, lat, lng; **available drivers only** |
| Redis `driver_location:{driver_id}` (string, **expires 30 s** after the last ping) | lat, lng, market_id |

## 7. High-Level Architecture
```mermaid
flowchart TB
  CL(["<b>Client</b><br/>rider and driver apps"])
  GW["<b>API Gateway & LB</b><br/>auth, routing, load balancing"]
  RS["<b>Ride Service</b><br/>estimates, requests,<br/>accepts, ride status"]
  LS["<b>Location Service</b><br/>records driver locations"]
  MW["<b>Matching Worker</b><br/>finds and offers drivers"]
  RD[("<b>Redis</b><br/>driver locations")]
  PG[("<b>Postgres</b><br/>rides")]
  MS["<b>Maps Service</b><br/>external, routes<br/>and travel times"]
  PN["<b>APNs / FCM</b><br/>external, push notifications"]

  CL <--> GW
  GW -->|estimates, requests,<br/>accepts, ride polls| RS
  GW -->|location pings| LS
  LS --> RD
  RS -->|route for pickup<br/>to destination| MS
  RS <--> PG
  RS <-->|driver locations,<br/>busy drivers| RD
  MW <-->|due rides, offers| PG
  MW <-->|nearby drivers| RD
  MW -->|offers| PN
  RS -->|status changes| PN
  PN --> CL

  classDef external fill:#eeeeee,stroke:#888888,color:#222222
  classDef client fill:#dcfce7,stroke:#16a34a,color:#222222
  classDef service fill:#dbeafe,stroke:#3b82f6,color:#222222
  classDef store fill:#fef3c7,stroke:#d97706,color:#222222
  class MS,PN external
  class CL client
  class GW,RS,LS,MW service
  class RD,PG store
```
Green: client. Blue: our services. Yellow: stores. Gray: external, owned by another team.

## 8. How Each Functional Requirement Works
**FR1 Fare estimate** (decision 5)
1. The **Ride Service gets the route's distance and duration** from the **Maps Service**.
2. It **computes** `base + per_km × km + per_minute × min` and **returns the fare with a `quote_token`**, signed with a server key, holding quote_id, rider_id, pickup, dropoff, fare and expiry.

**FR2 Request a ride** (decisions 3, 5)
1. The **Ride Service verifies** the token's signature and expiry and **inserts** a `rides` row with status `matching` and `next_check_at = now()`; the insert is the enqueue. A retry hits the unique `quote_id` and **gets the same ride back**; a new quote from a rider who already has a ride hits the `rider_id` index and gets **409** (the error names which index).

**Driver locations** (decisions 2, 4), which FR3 and FR4 read
1. The **Location Service** maps each ping to its market and, in one pipelined round trip, **`SET`s `driver_location`** with a 30 s expiry and **`GEOADD`s** the driver to `available_drivers` if `available`, else **`ZREM`s** it.

**FR3 Match with a driver** (decisions 1, 2, 3, 4)
1. A **Matching Worker opens a transaction** and **locks due rides** (`WHERE status = 'matching' AND next_check_at <= now() FOR UPDATE SKIP LOCKED`), so no two workers take the same one.
2. It **searches a Redis replica** with `GEOSEARCH available_drivers:{market} FROMLONLAT … BYRADIUS 3 km ASC COUNT 20`, **skipping** drivers who declined this ride or haven't pinged for 30 s. If none is left, it **sets `next_check_at`** 2 s ahead, **doubling on each empty search up to 10 s** but never past the 2 min deadline, and commits.
3. It **records the offer** to the nearest one (`offered_driver_id`, `offer_expires_at = now() + 10 s`, `next_check_at = offer_expires_at`) and **commits**; if that driver already has an open offer, the **unique index rejects it** (in a savepoint) and the worker tries the next; if all 20 are taken, it **backs off as on an empty search**.
4. **After the commit**, it **sends the `ride_offer`** to the driver's phone as a **push notification** through **APNs/FCM**.
5. When the offer expires, a worker **locks the ride again**, adds the driver to `declined_driver_ids` and **offers the next one**; 2 min after the request it **sets `no_driver`** and notifies the rider.

**FR4 Accept, decline, drive** (decisions 1, 4)
1. On accept, the **Ride Service runs** `UPDATE rides SET driver_id = $d, status = 'accepted' WHERE ride_id = $r AND status = 'matching' AND offered_driver_id = $d AND offer_expires_at > now()`; **0 rows means 409**. If the unique index on active `driver_id` rejects it (the driver already has a ride), it returns **409** and **clears the offer as on a decline**, so the next driver gets it at once.
2. It **removes the driver from `available_drivers`**, **notifies the rider**, and returns pickup and drop-off for the app's navigation. The driver app then **pings `available: false`**.
3. The **rider app polls `GET /rides/{ride_id}`**, which the **Ride Service reads** from a **Postgres replica** plus the driver's `driver_location` in Redis.
4. On decline, the **Ride Service clears the offer**, adds the driver to `declined_driver_ids` and **sets `next_check_at = now()`**, so a worker offers the next driver at once.
5. Arrived, started and completed are each a **conditional `UPDATE`** on the previous status, **notified to the rider**; after completing, the driver pings `available: true`.

<details>
<summary>Edge cases: market borders, widening the search, vanished drivers, offers to busy drivers</summary>

- **Pickup near a market border:** the worker **also searches the neighboring market** when the pickup is within 3 km of it.
- **No driver within 3 km:** after 30 s the search **widens to 6 km**.
- **Driver changes market:** `SET … GET` returns the old `market_id`, and the Location Service **`ZREM`s the driver there**.
- **Driver vanishes** (app killed, phone off): `driver_location` expires and the worker **removes the driver from the geo set** when it meets them.
- **Offer to a driver already on a ride** (a ping in flight, or a replica a few ms behind): the app **auto-declines it**, and the active `driver_id` index **rejects any accept**.

</details>

## 9. Deep Dive

### Component tech choices
Postgres is decisions 1 and 3, Redis decision 2, HTTP with push decision 4. The rest:

<details>
<summary>Routine choices: keep-alive connections, pipelined writes, read replicas</summary>

- **Pings: HTTP/2 on a kept-alive connection**, not a new one per ping: no TLS handshake every 4 s.
- **Ping write: pipelined commands**, not a Lua script: the two keys sit on different shards. If one write fails, **the next ping fixes it**.
- **Rider polls: a Postgres read replica**, not a Redis copy of ride status: no second copy to keep current.

</details>

### Correctness: no double booking, fare as quoted, no stuck request (decisions 1–5)
The main risk is **two workers or two taps racing for one driver**. Every check uses **Postgres's clock and unique indexes**, so no race depends on app or server timing. A unique-index rejection is **never retried as is**: it means another request got there first, so the caller moves on (next driver, existing ride, or 409).

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Two workers pick the same nearest driver** for different rides. | The **unique index on `offered_driver_id`** lets one offer through; the other worker **takes its next candidate**. | Marking drivers busy in Redis first: a second copy that can disagree with Postgres. |
| **The accept arrives just as the offer expires.** | The accept and the re-offer both **compare `offer_expires_at` with Postgres's `now()`**, so **exactly one wins**. | App or server clocks: skewed by seconds. |
| **A driver accepts two rides** (two devices, stale app). | The **unique index on active `driver_id`** rejects the second: **409**, and that offer **goes to the next driver** at once. | — |
| **The rider taps twice, or the app retries.** | The **unique `quote_id`** returns the existing ride. A new quote while a ride is matching or under way gets **409** from the `rider_id` index. | An idempotency key table: the quote already identifies the request. |
| **The client sends a different fare**, or travel time changes after the quote. | The fare comes **only from the signed token**; a bad or expired one gets **400**, and the app re-estimates. | — |

**Failures: no stuck request.** Here the main risk is **a ride left in `matching` with nobody working on it**. Each step is **one transaction**, so a failed step leaves nothing half-written and the ride is due again at once.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **A Matching Worker crashes or stalls** mid-step. | Its **transaction rolls back**: at once on a crash, after a **1 s transaction timeout** on a stall, so it can't commit late. Another worker takes the ride. Page when the **oldest due ride waits > 5 s for 1 min**, and on any ride still `matching` 3 min after its request. | — (decision 3) |
| **A push notification is lost or late**, or a worker crashes before sending it. | The offer **expires in 10 s** and goes to the next driver; riders see every change in their **next poll**. Page when push errors > 1% for 5 min. | A second channel for offers: more to run, for a loss the timeout already covers. |

### Availability: 99.95%
The main risk is **the Postgres primary failing over**: requests and accepts stop everywhere for ~30 s, so the budget (~22 min a month) leaves room for a few failovers and one incident a person has to fix. Every other failure stops only part of the system. Page when **more than 0.05% of requests fail over 5 min**.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **The Postgres primary fails over** (~30 s). | **Requests and accepts fail** (CP); apps **retry with the same token**, which is idempotent. Rider polls continue from replicas. | An asynchronous standby: faster, but could lose the last accepts and double-book. |
| **A Redis shard fails over** (**~6–8 s**: a 5 s node timeout, then a replica is promoted). | Its markets **find no drivers** meanwhile; rides stay `matching` and are retried. The promoted replica **already has the locations**, and the next pings refresh them. | The default 15 s node timeout: ~15–20 s misses the 10 s target. |
| **The Maps Service is down.** | **Estimates fail**, so no new rides; rides under way continue. Page when estimate errors > 1% for 2 min. | Straight-line estimates: a fare we'd honor could be far off. |

**Assumed:** every service runs in **three zones**; the Postgres primary has a synchronous standby and Redis shards have replicas in other zones; the API Gateway & LB has several instances. A region outage of a few hours a year fits the budget. If Postgres is fully down, no ride can be requested or matched.

### Durability: no acknowledged ride lost
The main risk is **losing the primary with commits the standby doesn't have yet**. A commit is acknowledged only once the **synchronous standby** in another zone has it, so a failover loses nothing (RPO 0). **Continuous WAL archiving to S3** with daily snapshots restores to any second, against a bad migration or a mistaken delete. Page when the standby falls out of sync or archiving lags > 5 min.

### Performance
Each online path is a few in-memory or indexed reads plus at most one Maps call (300 ms), so **the naive design meets every target**; the worker's **100 ms poll** bounds the wait for a first offer. Polling that often is cheap: each poll reads only due rides through a **partial index on `next_check_at`**, so ~30 workers cost a few hundred small queries/s, however many rides wait. A queue would save at most those 100 ms, at the cost decision 3 names; if it's ever needed, **`LISTEN/NOTIFY`** on insert wakes a worker at once. The offer and milestone targets **rest on push delivery**, which we don't run: apps report when each notification arrives, and we page when its p95 passes 1 s.

### Scalability
| Bottleneck | Limit at peak | Resolution |
|---|---|---|
| **Ping requests** | **250k HTTP requests/s** | The Location Service is **stateless**, ~50 instances; kept-alive connections. |
| **Ping writes** | **~500k Redis commands/s** (two per ping), too many for one node | ~10 shards. Geo sets are **one per market** (`{market_id}` hash tag); the busiest, ~27k pings/s, fits one shard. `driver_location` keys spread by driver. |
| **Rider polls** | **~50k/s**, ~80k/s in a burst: too many for the primary | **3–4 Postgres read replicas**, one primary-key read each, plus a Redis `GET`. |
| **Postgres writes** | ~8k/s at peak (~10 per ride, plus empty-search retries), ~15k/s in a burst | **One primary** is enough; ~2 TB for 90 days. |
| **Hot-area burst** | ~1k ride requests/s from one venue, with few drivers: up to **~120k rides waiting**; a 2 s retry means **~60k searches and Postgres writes/s** | **Empty searches back off** to every 10 s: ~12k/s of each. **Searches go to 2–3 Redis replicas** of the shard; a driver a few ms stale auto-declines. Stateless services **pre-scale** for scheduled events. Not smaller area cells: one venue's searches all read the same cells. |
| **Dense areas** | A `GEOSEARCH` scans every available driver in the radius: a few thousand downtown | `COUNT 20` stops early: ~1 ms each. |

The Ride Service and Matching Workers scale out; push is ~5k/s; all driver locations take ~200 MB.

**If requirements grow:** run **one copy per region**, since markets never share drivers; past ~5× rides in one region, **shard Postgres by `market_id`**, which every query and unique index already includes. **99.99%** would need a second region: one regional incident a year would use its whole budget (~53 min).
