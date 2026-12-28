---
name: code-guardrails
description: Guardrails for writing and reviewing code. Checks the basics on every change, and risk areas (concurrency, failures, migrations, security, compliance…) only when the diff touches them. Use when implementing a feature, fixing a bug, refactoring, preparing a PR, or reviewing a diff or PR.
---

# Code Guardrails

## 1. Pick the focus
Read the change's intent (request, PR description, ticket) and enough surrounding code to judge it. Then:
- **Core checks** (section 2) always apply.
- **Risk checks** (section 3) apply only if the change matches the trigger. Go through every row, so nothing is missed. If you can't tell, look at the code; if still unsure, treat it as matched. Within a matched row, apply only the items that fit (a browser request may need an error state, not a circuit breaker).
- **Depth follows damage.** Go deepest where a mistake is hard to undo or reaches many users: money, data loss, permissions, migrations. Prototypes, local tooling and docs get a light pass. A one-line config change can still be high risk: judge by effect, not size.

## 2. Core checks: every change

**Scope**
- One purpose per PR. Move refactoring to its own PR unless it is tiny.
- YAGNI: build only the behavior needed now, not options for a possible future. Exception: decisions that are hard to reverse (section 3). There, keep the way out open, but still don't build the future feature.
- No unrelated edits, dead code or debugging leftovers.

**Correctness**
- Does it do what was intended?
- Edge cases: empty, null, boundary and invalid input; illegal state transitions; in a UI, the loading, empty and error states.
- Numbers: money and other exact amounts use decimals or integer minor units (cents), never floating point; floats are compared with a tolerance, not `==`; rounding is explicit.
- No state leaks from one call to the next: no mutable default arguments (Python's `tags=[]` is one list shared by every call), and no per-call data kept in global, static or singleton fields.
- Errors are handled or passed on with their context: never swallowed, or hidden behind a default value that looks like success.
- Is everything that depends on the changed behavior updated too: callers, consumers, config, docs?

**Design**
- **KISS:** prefer the simplest design that meets the need.
- **DRY:** reuse what the repo already has; keep each rule in one place. Code that only looks alike can stay separate.
- **Modularity:** high cohesion, low coupling. Callers don't need to know internals, and a unit talks only to its direct collaborators, not to what lies behind them (Law of Demeter).
- **Layers** (follow the repo's own if it has them): entry point translates input and output; service runs the use case; domain holds business rules, free of HTTP and SQL; data access only queries and calls. Simple CRUD doesn't need a domain model.
- **ORM by default:** access the database through an ORM, inside the data access layer. Raw SQL only where the ORM can't express the query or is measurably too slow: keep it in that layer, parameterized, with a comment saying why.
- **Schema changes go through a migration tool** (the ORM's own or a separate one), with versioned files in the repo: never by hand, or by code that alters tables at startup. Don't edit a migration that has been released; add a new one. The files themselves may be plain SQL.
- **Split a file or class** (single responsibility) when it mixes these layers, when a business rule can't be tested without a database or HTTP, or when it covers several topics that change separately. A long file is a signal to check for this.
- **Extract a function** when its name lets the reader skip the body, or when it is reused, hides real complexity, or needs its own test. Otherwise inline it, especially a one-to-three-line helper with a single caller: each needless jump slows the reader down.
- **Keep the rest together:** no layers or functions that only pass things along, no interface without a current need.
- **SOLID** and composition over inheritance, where they solve a current problem.
- No hidden side effects: the name or signature reveals writes, I/O and mutation.
- No hardcoded values that vary: put them in config. A value that has a business meaning, or is repeated with the same meaning, gets a named constant, defined once. Other literals can stay inline.
- Don't build on deprecated code. When deprecating, annotate it and name the replacement.

**Readability**
- Follow the repo's conventions first, then the Google style guide. Leave formatting to the linter.
- Names explain themselves. Comments say why, not what, except for complex algorithms and regexes.
- Return early, keep nesting shallow. Order functions from high level to low level.

**Tests**
- Would the test fail if the behavior broke?
- Cover the new behavior, its important edge cases and failure paths, and the bug being fixed.
- No test deleted or loosened just to make it pass.
- Not flaky: no dependence on real time, ordering, network or shared state.

## 3. Risk checks: only when triggered

| Trigger: the change… | Check |
|---|---|
| **Concurrency:** touches state that several actors can change | Race conditions (check-then-act); deadlock; starvation; locks are narrow, brief and not leaked |
| **Out-of-order arrival:** handles events, messages, webhooks or async responses that can arrive late or in a different order than they happened | Order comes from a version or sequence number set by the source, not from arrival time or clocks on different machines; an older update never overwrites a newer one (compare and write atomically); a late update doesn't bring back something deleted; an event that arrives before the one it depends on waits or is retried, not dropped; if processing must be in order, it is per entity (e.g. partition key), and still holds with parallel consumers, retries and replays; time-window results have a rule for late data; in a UI, a slow old response doesn't replace a newer one |
| **Partial failure:** calls another component, or writes in several steps | Timeout; bounded retries with backoff and jitter, for transient errors only, then dead-letter; idempotent if it can run twice; what must commit together does, with no remote call inside the transaction; fallback or circuit breaker if the dependency can drag this service down |
| **Data copies:** keeps the same data in more than one place | One source of truth; copies eventually reflect updates and deletes, even if messages are lost, duplicated or out of order; where a lasting mismatch would matter, a reconciliation job or alert catches it |
| **Rollout risk:** any new change | Backward and forward compatible; expand, migrate, contract; no long locks or downtime; backfill is throttled and can resume; feature flag, downgrade, rollback steps; observability (metrics with purpose; alerts with a runbook; logs and traces show why) |
| **Hard to reverse:** creates something others will depend on or that keeps accumulating, so undoing it later takes a migration or coordination, not just a code change (e.g. a public API, stored data, a new system or vendor) | Someone needs it now; it is the smallest commitment that meets that need; its cost stays acceptable as usage grows; there is a way to change, clean up and retire it |
| **Performance and resources:** queries or loads data that can grow, or opens connections or files | N+1 queries, missing index; bounded memory, batch and page size; concurrency limits low enough that one caller or tenant can't use up a shared resource, high enough not to become the bottleneck; connections and files closed |
| **Security and compliance:** handles untrusted input, permissions, secrets or new personal data, adds a dependency, or weakens a protection | Injection; authorization on the specific object; no secrets or personal data in code or logs; dependency is trusted and maintained; personal data: collect only what is needed, and follow the project's policy on access, retention and deletion |

## 4. When writing code
1. Before coding, note which risk checks are triggered and design for them.
2. Don't add protection for checks that aren't triggered (no retries, flags, caches or PII handling "just in case").
3. Before finishing, check your own diff against sections 2 and 3, fix what fails, and run the tests.
4. In the PR description: what and why; suggested review order, high level to low level; a GIF if the UI changed. Suggest the code owner as reviewer, or at least cc them.

## 5. When reviewing
**Report a finding only if** you can point to the line and say what input or situation leads to what bad result (for design and readability: what it makes harder). Verify it in the code first. If it depends on something you can't see, ask it as a question. Leave out personal taste, and problems that were there before unless this change makes them worse.

Order findings by severity:
- **Blocker:** unsafe to deploy, because it gives wrong results, loses data, causes an outage, or opens a security hole that is realistic to exploit and does serious harm.
- **Should fix:** a real cost soon, but safe to merge with a follow-up. Includes security holes that are hard to exploit or do little harm.
- **Nit:** optional; at most 3.

Output:
```
Verdict: approve | approve with comments | request changes
Focus: <triggered risk checks, and what triggered each>
Not triggered: <the other risk checks, names only>

1. [Blocker] path:line: problem → consequence → suggested fix
Questions: <only if any>
```
Finding nothing is a valid result: say so, and don't invent findings to fill the list.
