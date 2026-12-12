# Ride-Hailing (Uber) Design Doc

## 1. Functional Requirements
- **FR1** A rider enters a **pickup and a destination** and gets a **fare estimate**, **honored for 5 min**.
- **FR2** The rider **requests a ride at that fare**.
- **FR3** The system **matches the ride with a nearby, available driver**, or tells the rider **no driver was found within 2 min**.
- **FR4** The driver **accepts or declines** the offer **within 10 s**, then **navigates** to the pickup and the drop-off, marking arrived, started and completed.
- **Assumption:** driver apps send their location **every 4 s** while online.
- **Assumption:** markets (metro areas) and their rate cards, surge multiplier included, are set by the Pricing team in our `markets` and `rate_cards` tables.
- **Assumption:** the driver app gives turn-by-turn directions with a maps SDK, from the pickup and drop-off coordinates we send.
- **Out of scope:** payments, computing surge, ratings, shared and scheduled rides, ride history, driver onboarding, cancellation fees, own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Assigning drivers and ride status (FR2–FR4): CP.** During a partition, requests and accepts fail and the app retries; that beats giving one driver two riders. **Driver locations: AP**, a few seconds old is fine. **Fare estimates: AP**; a rate card a minute old is fine. |
| **Performance** | Fare estimate p95 **< 1 s**. Request, accept, decline p95 < 500 ms. First offer reaches a driver p99 **< 3 s** after the request. A driver's location is searchable **< 1 s** after it's sent and on the rider's map < 2 s. |

**Picked**
| Requirement | Target |
|---|---|
| **Correctness** | **No double booking**: a driver has at most **one open offer and one active ride**, a ride at most one driver. **The ride's fare is the quoted fare.** |
| **Fault tolerance** | **No stuck request**: every request ends **matched or "no driver"** within 2 min, even if servers fail; one failed server delays matching by **≤ 10 s**. |

**Not prioritized:** availability (covered under fault tolerance), durability (rides are in a managed Postgres; locations are resent every 4 s), audit (ride history is out of scope), security (auth at the gateway; no payment data here), fairness (spreading rides across drivers is out of scope: nearest first), low cost (no unusual spend: the Maps Service is another team's).

## 3. Key Decisions
| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | Many requests compete for the same nearby drivers; no driver may get two rides. | **Postgres alone decides who gets which driver**: **unique indexes** allow one open offer and one active ride per driver, and an accept is a **conditional `UPDATE`**. Offers go to **one driver at a time**. | A Redis lock per driver: lost on failover, so Postgres must check anyway, two places to keep in sync. Offering several drivers at once: they race, and the losers see "taken". | Every offer and accept writes the Postgres primary; while it fails over (~30 s) nothing is matched. A decline or timeout costs the rider up to 10 s. |
| 2 | Find nearby available drivers among **250k location pings/s**. | **Available drivers' locations live only in Redis** geo sets, **one per market**, and are **rebuilt by pings within 4 s**. | Postgres/PostGIS: 250k row updates/s to disk for data that's stale in 4 s. Our own quadtree service: more to build, shard and recover. | Lost on a Redis failover, so that market can't match for ~10 s |
| 3 | Matching takes up to 2 min of offers and timeouts, and must survive crashes. | **The `rides` row is the matching queue**: workers claim due rides with **`FOR UPDATE SKIP LOCKED`** and a **5 s lease** (`next_check_at`). | SQS or Kafka: a second write after the insert that can be lost in between, so it needs an outbox or a sweeper. A loop in the request handler: lost on a crash. | Workers poll the primary; matching throughput is tied to one database (~10× headroom) |
| 4 | An offer must reach the driver within its 10 s window. | **Each app keeps a WebSocket** to the Connection Service; messages reach its instance over **Redis sharded pub/sub**. | Drivers polling every 2 s: **~500k requests/s**, offers up to 2 s late. Push notifications (APNs/FCM): no guarantee on delivery or delay; used only when the app is in the background. | 1.5M stateful connections; pub/sub loses messages for a disconnected app, so **apps reload from Postgres on reconnect** |
| 5 | The rider must get the fare they were quoted. | **A signed quote token** carries the fare; requests use its fare, never one recomputed or sent by the client. | Storing quotes: a write per estimate and a lookup per request, for nothing the signature doesn't give. Recomputing at request time: surge may have moved. | A quote can't be revoked: a price change applies only after old quotes expire (5 min) |

## 4. Constraints
Assumed numbers for one country at Uber's size, with expected growth already included.

- **Traffic:** **1M drivers online** at peak, a ping every 4 s, so **250k pings/s**. 10M rides/day: ~115/s average, **~350/s peak**. ~5 fare estimates per ride, ~1.7k/s at peak. The busiest market has ~5% of drivers.
- **Data:** ~1 KB per ride, kept 90 days here (~900M rows), then exported to the data warehouse (another team).
- **Fixed limits:** routes and travel times come from the **Maps Service** (another team), p99 300 ms.

## 5. API
`location` below means `{lat, lng}`.

**Fare estimate (FR1)**
- `POST /fare-estimates {pickup: location, dropoff: location, vehicle_type // e.g. uberx} -> {fare, currency, quote_token // signed, valid 5 min}`

**Request a ride (FR2)**
- `POST /rides {quote_token} -> {ride_id, status // matching}`: the **same `quote_token` returns the same ride**, so retries are safe.

**Live connection (FR3, FR4)**
- `WebSocket /connect`: one per app while a driver is online or a rider has a ride under way.
  - Driver sends `ping {location, available // online and not on a ride}` every 4 s.
  - Server sends drivers `ride_offer {ride_id, pickup, dropoff, fare, expires_at}`.
  - Server sends riders `ride_update {ride_id, status, driver // name, vehicle}` on every status change, and `driver_location {location}` every 4 s once a driver is assigned.

**Respond and drive (FR4)**
- `POST /rides/{ride_id}/accept -> {pickup, dropoff, rider}`: **409** if the offer expired or is someone else's.
- `POST /rides/{ride_id}/decline -> 204`
- `POST /rides/{ride_id}/status {status // arrived, in_progress, completed} -> 204`: **409** unless it follows the current status.

<details>
<summary>Reload, cancel, and access rules</summary>

- **Reload:** `GET /rides/{ride_id} -> {status, driver, offer}`, called by the app after reconnecting.
- **Cancel:** `POST /rides/{ride_id}/cancel -> 204`, by the rider before `in_progress`; the driver goes back to available.
- **Access:** the API Gateway validates the token; **a driver may act only on rides offered or assigned to them**, a rider only on their own.

</details>

## 6. Database Schema
"Active" below means accepted, arrived or in_progress.

| Store / table | Fields |
|---|---|
| Postgres `rides` | ride_id (PK), quote_id (unique), rider_id (unique while matching or active), market_id, pickup, dropoff, fare, status (matching, accepted, arrived, in_progress, completed, cancelled, no_driver), offered_driver_id (**unique while matching**), offer_expires_at, declined_driver_ids, next_check_at (index while matching), driver_id (**unique while active**), created_at |
| Postgres `markets` | market_id (PK), boundary |
| Postgres `rate_cards` | market_id + vehicle_type (PK), base_fare, per_km, per_minute, minimum_fare, surge_multiplier |
| Redis `available_drivers:{market_id}` (geo set) | driver_id, lat, lng; **available drivers only** |
| Redis `driver_last_ping:{market_id}` (hash) | driver_id (field), last_ping_at |

## 7. High-Level Architecture
```mermaid
flowchart TB
  CL(["<b>Client</b><br/>rider and driver apps"])
  GW["<b>API Gateway & LB</b><br/>auth, routing, load balancing"]
  RS["<b>Ride Service</b><br/>estimates, requests,<br/>accepts, ride status"]
  CS["<b>Connection Service</b><br/>app WebSockets,<br/>driver locations"]
  MW["<b>Matching Worker</b><br/>finds and offers drivers"]
  RD[("<b>Redis</b><br/>available drivers,<br/>pub/sub")]
  PG[("<b>Postgres</b><br/>rides, markets,<br/>rate cards")]
  MS["<b>Maps Service</b><br/>external, routes<br/>and travel times"]

  CL <--> GW
  GW -->|estimates, requests,<br/>accept, decline| RS
  GW <-->|pings, offers,<br/>ride updates| CS
  RS -->|route for pickup<br/>to destination| MS
  RS <--> PG
  RS -->|ride updates| RD
  MW <-->|claim rides, offers| PG
  MW <-->|nearby drivers, offers| RD
  CS <-->|locations, messages| RD
  CS -->|open offer and ride<br/>on connect| PG

  classDef external fill:#eeeeee,stroke:#888888,color:#222222
  classDef client fill:#dcfce7,stroke:#16a34a,color:#222222
  classDef service fill:#dbeafe,stroke:#3b82f6,color:#222222
  classDef store fill:#fef3c7,stroke:#d97706,color:#222222
  class MS external
  class CL client
  class GW,RS,CS,MW service
  class RD,PG store
```
Green: client. Blue: our services. Yellow: stores. Gray: external, owned by another team.

## 8. How Each Functional Requirement Works
**FR1 Fare estimate** (decision 5)
1. The **Ride Service gets the route's distance and duration** from the **Maps Service** and **reads the market's rate card** from Postgres.
2. It **computes** `(base + per_km × km + per_minute × min) × surge` and **returns it with a `quote_token`**, signed with a server key, holding quote_id, rider_id, pickup, dropoff, fare and expiry.

**FR2 Request a ride** (decisions 3, 5)
1. The **Ride Service verifies** the token's signature and expiry and **inserts** a `rides` row with status `matching` and `next_check_at = now()`; the insert is the enqueue. A retry hits the unique `quote_id` and **gets the same ride back**.

**Driver locations** (decisions 2, 4), which FR3 reads
1. The **Connection Service** maps each ping to its market and **runs one Lua script** in Redis: `GEOADD` to `available_drivers` and `HSET` `driver_last_ping` if `available`, else `ZREM`.
2. If the driver has an active ride, it also **publishes** the location to the rider's channel, which the **rider's Connection Service instance pushes** to the rider app. Each driver connection keeps its active ride in memory, loaded on connect and updated by the ride messages it delivers.

**FR3 Match with a driver** (decisions 1, 2, 3, 4)
1. A **Matching Worker claims due rides** (`WHERE status = 'matching' AND next_check_at <= now() FOR UPDATE SKIP LOCKED`), **moving `next_check_at` 5 s out** as a lease.
2. It **searches Redis** with `GEOSEARCH available_drivers:{market} FROMLONLAT … BYRADIUS 3 km ASC COUNT 20` and **skips** drivers who declined this ride or haven't pinged for 30 s.
3. It **records the offer** to the nearest one in the ride row (`offered_driver_id`, `offer_expires_at = now() + 10 s`, `next_check_at = offer_expires_at`); if that driver already has an open offer, the **unique index rejects it** and the worker tries the next.
4. It **publishes `ride_offer`** to the driver's channel, and the **Connection Service pushes** it over the driver's WebSocket.
5. When the offer expires, a worker **claims the ride again**, adds the driver to `declined_driver_ids` and **offers the next one**; 2 min after the request it **sets `no_driver`** and tells the rider.

**FR4 Accept, decline, drive** (decision 1)
1. On accept, the **Ride Service runs** `UPDATE rides SET driver_id = $d, status = 'accepted' WHERE ride_id = $r AND status = 'matching' AND offered_driver_id = $d AND offer_expires_at > now()`; **0 rows means 409**, and the unique index on active `driver_id` blocks a second ride.
2. It **removes the driver from `available_drivers`**, **publishes `ride_update`** with the driver's details to the rider and the ride to the driver's connection, and returns pickup and drop-off for the app's navigation. The driver app then **pings `available: false`**.
3. On decline, the **Ride Service clears the offer**, adds the driver to `declined_driver_ids` and **sets `next_check_at = now()`**, so a worker offers the next driver at once.
4. Arrived, started and completed are each a **conditional `UPDATE`** on the previous status, **pushed to the rider**; after completing, the driver app pings `available: true` again.

<details>
<summary>Edge cases: market borders, widening the search, stale drivers, offline apps</summary>

- **Pickup near a market border:** the worker **also searches the neighboring market** when the pickup is within 3 km of it.
- **No driver within 3 km:** after 30 s the search **widens to 6 km**.
- **Driver changes market:** the Connection Service **`ZREM`s it from the old market**'s set on the first ping in the new one.
- **Driver vanishes** (app killed, phone off): the worker **removes candidates** that haven't pinged for 30 s.
- **App in the background:** offers and ride updates **also go out as push notifications** (APNs/FCM).
- **Offer to a driver already on a ride** (a ping in flight re-added them): the app **auto-declines it**, and the unique index on active `driver_id` **rejects any accept**.

</details>

## 9. Deep Dive

### Component tech choices
Postgres's role is decisions 1 and 3, Redis geo sets decision 2, WebSockets decision 4. The rest could be swapped without changing the design:

<details>
<summary>Routine choices: sharded pub/sub, WebSocket over SSE, Lua script</summary>

- **Routing messages: Redis sharded pub/sub** (`SSUBSCRIBE`/`SPUBLISH`, one channel per user), not a registry of which instance holds which user plus direct calls: that's a table to keep current through reconnects. Not Kafka: a topic per user doesn't scale, and replay isn't needed since apps reload on reconnect.
- **Connection: WebSocket**, not SSE: drivers **send pings up** the same connection that brings offers down.
- **Ping write: one Lua script**, not separate commands: one round trip, and the geo set and the last-ping hash **never disagree**. Both keys share the `{market_id}` hash tag, so they live on the same shard.

</details>

### Correctness: no double booking, fare as quoted (decisions 1, 5)
The main risk is **two workers or two taps racing for one driver**. Every check uses **Postgres's clock and unique indexes**, so no race depends on app or server timing.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **Two workers pick the same nearest driver** for different rides. | The **unique index on `offered_driver_id`** lets one offer through; the other worker **takes its next candidate**. | Marking drivers busy in Redis first: a second copy of state that can disagree with Postgres. |
| **The accept arrives just as the offer expires.** | Both the accept and the worker's re-offer are **conditional on `offer_expires_at` vs `now()`** in Postgres, so **exactly one wins**. | Comparing app and server clocks: skewed by seconds. |
| **A driver accepts two rides** (two devices, stale app). | The **unique index on active `driver_id`** rejects the second: **409**. | — |
| **The rider taps twice, or the app retries.** | The **unique `quote_id`** returns the existing ride. A rider can also have **only one active ride**. | An idempotency key table: the quote already identifies the request. |
| **The client sends a different fare**, or surge changes after the quote. | The fare comes **only from the signed token**; a bad signature or expired quote gets **400**, and the app re-estimates. | — |

### Fault tolerance: no stuck request (decisions 2, 3, 4)
The main risk is **a ride left in `matching` with nobody working on it**. Because the row itself is the queue, a crash never loses the work: the lease runs out and another worker picks it up. Each step is a **conditional update** on the ride's state, so running one twice is harmless.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **A Matching Worker crashes** mid-step. | Its **lease expires within 5 s** and another worker claims the ride. Page when the **oldest due ride waits > 5 s for 1 min**. | Holding the row lock for the whole step: an accept would wait on it. |
| **A Connection Service instance dies.** | Apps **reconnect with jitter** to another instance, which **reloads the open offer and active ride** from Postgres. An offer published meanwhile is lost; it **expires in 10 s** and goes to the next driver. | Buffering messages per user: state per user for a gap the 10 s timeout already covers. |
| **A Redis shard fails over** (~10 s). | Its markets **find no drivers** for ~10 s; rides stay `matching` and are retried. **Pings refill it within 4 s.** Rider maps pause meanwhile. | Persisting locations: 250k disk writes/s for data replaced every 4 s. |
| **The Postgres primary fails over** (~30 s). | **Requests and accepts fail** (CP), and apps **retry with the same token**, which is idempotent. Matching resumes where the rows left it. | An asynchronous replica: faster failover, but the last offers or accepts could be lost and double-booked. |
| **The Maps Service is down.** | **Estimates fail**, so no new rides; rides under way continue. Page when estimate errors > 1% for 2 min. | Estimating from straight-line distance: we'd honor a fare that can be far off. |
| **A ride is still `matching` 3 min after its request.** | Only possible if **no worker is running**; page on the first one. | — |

**Assumed:** the Postgres primary has a synchronous standby in another zone, Redis shards have replicas, and the API Gateway & LB runs on several instances. If Postgres is fully down, no ride can be requested or matched.

### Performance
Each online path is a few in-memory or indexed reads plus at most one Maps call (300 ms), so **the naive design meets every target**. The worker's **100 ms poll** bounds the wait between a request and its first offer.

### Scalability
| Bottleneck | Limit at peak | Resolution |
|---|---|---|
| **Ping writes** | **250k pings/s**, too many for one Redis node | **Shard by market** (`{market_id}` hash tag), ~10 shards. The busiest market, ~12.5k pings/s, fits one shard; one that outgrows it **splits into areas** within the market. |
| **Rider location messages** | ~100k/s (~40% of drivers on a ride). Classic `PUBLISH` in Redis Cluster goes to **every node: ~1M messages/s** at 10 nodes. | **Sharded pub/sub** sends each only to the shard that owns the channel. |
| **Connections** | **~1.5M WebSockets**; a deploy or crash reconnects many at once | ~30 instances at ~50k each; apps **reconnect with jitter**, and deploys drain instances one by one. |
| **Postgres writes** | ~5k/s at peak (about 10 writes per ride, plus worker claims) | **One primary** is enough; 900M rows (~1 TB) for 90 days. |
| **Dense areas** | A `GEOSEARCH` scans every driver within the radius: a few thousand downtown | `COUNT 20` stops early; ~1 ms each at 350 searches/s. |

The Ride Service and Matching Workers scale out; all driver locations take ~200 MB of memory.

**If requirements grow:** more countries run **one copy of the system per region**, since markets never share drivers. Past ~10× rides in one region, **shard Postgres by `market_id`**: every query and unique index already stays within one market.
