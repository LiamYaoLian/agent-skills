# Google Docs Design Doc

## 1. Functional Requirements
- **FR1** Users **create** new documents.
- **FR2** Up to **100 users edit the same document at once**.
- **FR3** Editors **see each other's changes in real time**.
- **FR4** Editors **see who else is in the document** (presence) and **where their cursors are**.
- **Assumption:** any signed-in user with the link can edit.
- **Out of scope:** per-user permissions, view-only audiences, listing and searching documents, comments, version history, images, editing offline for long periods (short disconnects are covered), own user/auth.

## 2. Non-Functional Requirements

**Always required**
| Requirement | Target |
|---|---|
| **Consistency vs. availability** | **Creating and editing: CP.** Every document has one order of edits. If that order can't be saved, edits wait in the author's browser, marked "not saved", because two diverged copies are worse than a delay. **Presence and cursors: AP.** |
| **Performance** | Your own typing shows **immediately**. Others see it in p95 **< 300 ms**, of which the server takes p99 **< 50 ms**. Opening a document: p95 **< 1 s**. |

**Picked**
| Requirement | Target |
|---|---|
| **Correctness** | **All editors end up with the same document**, and every edit is applied **exactly once**. |
| **Durability** | **No edit shown as saved is ever lost.** |
| **Availability** | **99.95%** for opening and editing. One failed server interrupts its documents for **10 s** at most, and users can keep typing meanwhile. |

**Not prioritized:** fault tolerance (covered under correctness and durability), security (link access only), audit (not needed), fairness (100 editors per document is the only limit needed), low cost (the main cost is in Scalability).

## 3. Key Decisions

| # | Hard problem | Decision | Rejected, and why | Cost we accept |
|---|---|---|---|---|
| 1 | Two people type in the same place at once, and neither can wait for the network. | **Apply your own edits locally at once.** The server puts all edits in one order and **shifts each one to account for those it hadn't seen** (operational transformation, OT). | Locking paragraphs: blocks other editors. Last write wins: loses text. CRDTs: compared in section 9. | Every pair of operation types needs a transform rule, and these are easy to get wrong |
| 2 | Each document needs a single order of edits, delivered to everyone fast. | **One server instance owns each open document**: the gateway sends all its editors there, by `document_id`. | Any instance, linked by Redis pub/sub: instances would race for the next position on every edit, and each edit takes an extra hop. | A failed instance interrupts its documents; a document can't outgrow one instance, which the limit of 100 editors prevents |
| 3 | An instance can crash mid-edit, or keep writing after another has taken over. | **Save before telling anyone**, by inserting the document's **next revision number only if it isn't taken**. | Relying on a lock: a paused instance can wake up and write after its lock expired. Saving in the background: a crash loses edits that others already saw. | ~10 ms more before others see an edit; one database write for nearly every edit |
| 4 | 10,000 edits per document is slow to replay and **~5 PB** to keep. | **Save a snapshot** (the full document) regularly, and **let edits expire after 3 days**. | Keeping only edits: too slow and too big. Saving the full document on every edit: 50 KB written for a ~100 B change. | No version history; a job must catch documents whose snapshot was missed |
| 5 | Cursors move constantly, and are worthless a second later. | Keep them **only in the owner's memory**, and send them over the same WebSocket. | Storing them in Redis: millions of writes/s for data only one instance uses. | Cursors vanish for a moment after a failover |

## 4. Constraints
The numbers are given, and taken as peak with growth included, unless marked as assumed.

- **Traffic:**
  - **5M concurrent editing sessions**, ~3 per document, so ~1.7M documents open at once. A session is one connected editor: 5M × 2 edits/s gives the **10M edits/s** peak.
  - Average traffic is a third of the peak, ~3M edits/s (assumed).
- **Data:** **5B documents**, 50M active per day; ~50 KB and ~10,000 edits each; ~100 B per edit (assumed).
- **Fixed limits:** at most **100 editors** per document.

## 5. API
`operation` means `{type // insert, delete or format, position, text | length, style}`. `edit` means `{edit_id // random, set by the client, session_id, operations}`. `commit` means `{revision, edits}`: edits saved together.

**Create (FR1)**
- `PUT /documents/{document_id} {title} -> 201`. The client picks a random UUID, so **a retry can't create a second document**.

**Edit together (FR2, FR3, FR4)**
- `WebSocket /documents/{document_id}/session?last_revision // only when reconnecting`

| Direction | Message | Meaning |
|---|---|---|
| Server → client | `opened {session_id, revision, content, editors:[{session_id, name, cursor}]}` | Full document, on first connecting |
| Server → client | `caught_up {session_id, commits, editors}` | Only what was missed, on reconnecting |
| Client → server | `edit {edit_id, base_revision // last revision the client has, operations}` | **One at a time**: the next waits until this one is saved |
| Server → client | `commit {revision, edits}` | Sent to all editors. **For the author, it means "saved"** |
| Both | `cursor {session_id, revision, position, selection_end}` | Cursor moved without typing |
| Server → client | `editor_joined`, `editor_left` | Presence |

<details>
<summary>Limits and errors</summary>

- **Too many editors:** the 101st connection is closed with **`document_full`**.
- **Size:** at most **5 MB** per document and **64 KB** per edit; the client splits larger pastes.
- **Existing ID:** creating a `document_id` that belongs to another user returns **409**.
- **Reconnecting after the missed commits expired:** the client gets **`opened`** instead of `caught_up`, and shows its unsaved text for the user to copy.

</details>

## 6. Database Schema
| Store / table | Fields |
|---|---|
| DynamoDB `documents` | document_id (PK), title, creator_id, created_at, snapshot_revision, owner_instance, unsnapshotted_since (index, split into 100 buckets by hash of document_id; time of the oldest edit not in a snapshot, empty if none) |
| DynamoDB `commits` (expire after 3 days) | document_id (partition key), revision (sort key), edits: [edit] |
| S3 `snapshots/{document_id}/{revision}` | content |

## 7. High-Level Architecture
```mermaid
flowchart TB
  CL(["<b>Client</b><br/>applies and transforms edits"])
  GW["<b>API Gateway & LB</b><br/>auth, routing by document"]
  DS["<b>Document Service</b><br/>orders, saves,<br/>broadcasts edits"]
  SW["<b>Snapshot Sweeper</b><br/>finds missed snapshots"]
  DB[("<b>DynamoDB</b><br/>documents, recent commits")]
  S3[("<b>S3</b><br/>snapshots")]

  CL <-->|edits, cursors| GW
  GW <--> DS
  DS <-->|commits| DB
  DS <-->|snapshots| S3
  DB -->|overdue documents| SW
  SW -->|request snapshot| DS

  classDef client fill:#dcfce7,stroke:#16a34a,color:#222222
  classDef service fill:#dbeafe,stroke:#3b82f6,color:#222222
  classDef store fill:#fef3c7,stroke:#d97706,color:#222222
  class CL client
  class GW,DS,SW service
  class DB,S3 store
```
Green: client. Blue: our services. Yellow: stores.

## 8. How Each Functional Requirement Works
**FR1 Create a document**
1. The **Document Service inserts** a row into **DynamoDB** `documents` if the ID is new, and the **Client opens** it as below.

**Opening a document** (decisions 2, 4)
1. The **Client connects** over WebSocket, and the **API Gateway & LB routes** it by consistent hashing on `document_id` to **the instance that owns the document**.
2. If the document isn't in memory, the **Document Service loads** the latest snapshot from **S3** and **applies** the later commits from **DynamoDB**.
3. The **Document Service sends** the content, its revision and the current editors.

**FR2 Edit at the same time** (decisions 1, 3)
1. The **Client applies** the edit locally, then **sends** it with its `base_revision`; anything typed while waiting goes into the next edit.
2. The **Document Service transforms** it against every commit after `base_revision`.
3. The **Document Service inserts** the result into **DynamoDB** `commits` as the next revision, **only if that revision doesn't exist**. Edits that arrive during this write go into the next commit together.

Example: the text is `cat` at revision 7. Ana adds `s` at position 3, while Ben adds `the ` at position 0.

| | Ben's edit arrives first | Then Ana's, also based on revision 7 |
|---|---|---|
| **Server** | Saved as revision 8: `the cat` | **Shifted by 4**, to position 7, and saved as revision 9: `the cats` |
| **Ana's screen** (`cats`) | Receives Ben's edit: `the cats` | Already applied; now marked as saved |
| **Ben's screen** (`the cat`) | Already applied; now marked as saved | Receives the shifted edit: `the cats` |

**FR3 See changes in real time** (decision 2)
1. Once the commit is saved, the **Document Service applies** it in memory and **sends** it to every editor; all of them are connected to this instance.
2. Each **Client transforms** it against its own unsaved edits and **applies** it.

**FR4 See presence and cursors** (decision 5)
1. The **Client sends** its cursor when it moves without typing, at most 10 times/s; while typing, the edit itself shows where the cursor is.
2. The **Document Service keeps** the latest cursor of each editor in memory, **shifts** it to the current revision, and **sends** all that changed as one message every 100 ms.
3. Each **Client shifts** the cursors it shows as new edits arrive, so they stay on the right character.
4. When a connection closes, or is silent for 20 s (clients ping every 10 s), the **Document Service announces** that the editor left.

**Saving snapshots** (decision 4)
1. Every 1,000 edits, every 10 min while there are new ones, and when the last editor leaves, the **Document Service writes** the document to **S3**, then **updates** `snapshot_revision` and `unsnapshotted_since` in **DynamoDB**.
2. Every hour, the **Snapshot Sweeper finds** documents whose `unsnapshotted_since` is over 1 h old (their instance crashed and nobody reopened them), and **asks** the **Document Service** to load and snapshot them.

<details>
<summary>Edge cases: same position, deleted text, undo, slow clients, snapshot races</summary>

- **Two inserts at the same position:** the one **saved first goes first**, on the server and on every client.
- **Typing inside text someone else is deleting:** the **new text is kept**, and the text around it is deleted.
- **Undo:** reverses **only your own** last edit, sent as a new edit and transformed like any other.
- **Slow client:** if over 1 MB is waiting to be sent to it, the server **disconnects it**; it reconnects and catches up.
- **`unsnapshotted_since` must never be missing:** the first commit after loading, or after a snapshot that covers everything, **sets it in the same transaction**, along with `owner_instance`.
- **An old owner saves a snapshot late:** the update in DynamoDB **is rejected** unless it is still the `owner_instance`.
- **Old snapshots:** deleted once the new one is in `documents`. A reader that finds its snapshot gone **reads `documents` again**.

</details>

## 9. Deep Dive

### Component tech choices
OT, one owner per document, saving before sending, snapshots and in-memory cursors are decisions 1–5. The rest could be swapped:

<details>
<summary>Routine choices: DynamoDB, S3, WebSocket, consistent hashing</summary>

- **Commits and documents: DynamoDB**, not Cassandra or sharded Postgres. It has **cheap insert-if-absent** (Cassandra needs several round trips between replicas) and **deletes expired rows by itself** (Postgres would have to delete and vacuum millions of rows/s).
- **Snapshots: S3**, not DynamoDB. DynamoDB items stop at **400 KB**, and S3 storage is about 10× cheaper.
- **Connection: WebSocket**, not SSE plus POST. Both sides send all the time, and **one ordered connection** carries everything.
- **Routing: consistent hashing**, not a table of which instance owns which document. There's **nothing to store or look up**, and adding an instance moves only a small share of documents.

</details>

### OT vs. CRDT (decision 1)
A CRDT (a data type whose copies merge in any order) gives each character a permanent ID, so edits refer to IDs instead of positions.

| | OT (chosen) | CRDT |
|---|---|---|
| **Needs a central server** | Yes, to order edits. **We need one anyway**, to save and broadcast them | No; best for peer-to-peer or long offline editing, both out of scope |
| **Data stored** | **Plain text and styles** | Also IDs, and usually markers for deleted text, across 5B documents |
| **Hard part** | Transform rules. A single server order keeps them simpler: **each client only reconciles with the server**, never with other clients | Rich text rules, and cleaning up deleted text safely |

### Correctness: same document, each edit once (decisions 1, 2, 3)
The main risk is **two instances owning one document**, for example while gateways learn at different times that an instance was added. Both can't save the same revision: the loser finds it taken, so **the order never splits**.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **An instance finds its next revision taken.** | It **reads the commits it missed**. If it's still the owner by the current instance list, it transforms its edits again and retries; if not, it **disconnects its clients**, who reconnect to the new owner. | Overwriting: loses the other instance's edits. |
| **An old owner with no new edits never finds out**, so its editors miss changes. | Instances watch the same instance list as the gateways, and **drop documents they no longer own**. One that can't read the list **checks DynamoDB for others' commits** every 5 s until it can. | Dropping every document when the list can't be read: if the list goes down, all 5M editors are disconnected. |
| **The connection drops before "saved" arrives**, so the client can't tell if its edit was saved. | It reconnects with `last_revision` and looks for its **`edit_id`** in the missed commits, then resends only if it's absent. The server also **skips an `edit_id`** found in any commit after `base_revision`. | Always resending: the text appears twice. |
| **A write to DynamoDB times out**, and may have succeeded. | **Retry the same insert.** If the revision is taken, compare the `edit_id`s: the same ones mean it was saved. | Moving on to the next revision: can save the edit twice. |
| **A bug in a transform rule** makes screens differ, with no error. | Every 100th commit carries a **checksum of the document**. A client with no unsaved edits compares it, and reloads if it differs. Page on any mismatch. Before release, test the rules with random concurrent edits. | Trusting the rules: users would find out first. |

### Durability: no saved edit lost (decisions 3, 4)
An edit is "saved" only after DynamoDB has stored it in several data centers. The main risk is then **commits expiring before a snapshot includes them**.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **An instance crashes, and nobody reopens the document.** | The **Snapshot Sweeper** saves it within ~2 h, long before the 3 days are over. **Page if any document is over 24 h overdue**, or if the sweeper hasn't finished a run in 3 h. | Deleting commits only after a snapshot: safe without a sweeper, but a delete for every write doubles the write cost. |
| **A snapshot is wrong** because of a bug. | **S3 versioning keeps deleted snapshots for 3 days**, so the document can be rebuilt from an older one and the commits. | Keeping all snapshots: mostly copies of the same text. |
| **The browser closes with unsaved edits.** | The client shows **"not saved"** and warns before closing. Those edits can be lost, but were never shown as saved. | Full offline storage: out of scope. |

### Availability: 99.95%, 10 s per failure (decision 2)
The main risk is **an instance failure, which disconnects ~20k editors**. Documents don't need to be copied to a standby, since any instance can rebuild one from S3 and DynamoDB.

| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **An instance crashes or hangs.** | Gateways drop it after ~5 s of failed health checks. Clients **reconnect to the new owner** at random moments over 2 s, and catch up. Typing continues locally. | A standby for each document: saves a few seconds, for twice the memory and a second copy to keep in sync. |
| **A deployment restarts every instance.** | Each one **saves its snapshots and hands over its documents gradually**; their editors reconnect in ~1 s. | Killing it: every deployment becomes a 10 s failure. |
| **One document crashes its owner, then the next owner.** | The size limits in section 5, and **errors close only that document**. Page if a document fails to load 3 times. | Restart and retry: one document could take down every instance in turn. |

**Assumed:** DynamoDB and S3 stay up across data centers. If DynamoDB doesn't, nothing can be saved: open documents stay on screen, marked "not saved". Page when over 1% of commits fail for 1 min.

### Performance
- **Typing:** applied locally (decision 1), so the network never delays it.
- **Others' edits:** **one owner in memory** (decision 2) leaves a single ~10 ms database write on the path, or two if a commit is already in progress. The rest of the 300 ms is network distance.
- **Opening:** replaying 10,000 edits would be too slow. With a snapshot (decision 4), it's **one S3 read and usually at most 1,000 edits**.

### Scalability
| Issue | Resolution | Not chosen, and why |
|---|---|---|
| **10M edits/s to save.** | Commits are **spread by `document_id`**, and no document comes near the limit of one partition (1,000 writes/s). With ~3 editors, few edits share a commit, so plan for ~10M writes/s. This is the **largest cost**: ~$20k per peak hour at on-demand list price. | One shared Kafka log for many documents: ~10× fewer writes, but loading one document means reading others' edits, and Kafka can't reject a taken revision. Reconsider if cost becomes a priority. |
| **5M connections, and each edit goes to ~3 editors.** | **~250 Document Service instances**, each with ~20k connections, ~40k edits/s in and ~120k messages/s out. Memory isn't the limit: ~7k open documents each, ~2 GB. | Separate connection servers: an extra hop, and the gateway already holds the client connections. |
| **100 people in one document.** | 200 edits/s × 100 editors is 20k messages/s, about a sixth of an instance's normal load. **Edits that share a commit** are sent together, which lowers it. Cursors add at most 1,000 messages/s. | Splitting a document across instances: there would no longer be one order. |
| **Storage.** | Snapshots: **~250 TB** (5B × 50 KB), plus ~40 TB of deleted ones kept 3 days. Commits: ~150 TB for 3 days, at ~200 B per row. | Keeping all edits: ~5 PB. |
| **Writing snapshots.** | Up to ~10k/s, ~500 MB/s, **spread by `document_id`** in S3. | A snapshot every 100 edits: 10× the writes, to save a few ms on opening. |

**If requirements grow:** for lower latency worldwide, give each document **a home region** near its creator and run one copy of the system per region. For large view-only audiences, add **relay servers** that receive commits from the owner and pass them on.
