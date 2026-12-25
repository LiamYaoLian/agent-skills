---
name: project-lead
description: Write or update a short engineering project plan, from PR/FAQ to timeline and status. Use when the user asks to plan, kick off, scope or lead a project, or update its status.
---

# Project Plan

Fill in the template: phrases, not paragraphs, two pages at most. Ask for missing facts in one go; mark what's still unknown `TBD`. Never invent names, dates or baselines.

- **Align first:** no system design or production code before the requirement approval. Before asking for it, look for gaps:
  - **Benefit → metric:** if the press release says "refunds arrive faster", the metric is refund time, not number of refund requests.
  - **Promise → acceptance criterion:** each thing the press release says a user can do has one.
  - **User flow → acceptance criterion:** each step, and each way it can fail, has one.
- **Achievable?** Check people, skills, time, and that other teams have agreed to their part. If not, cut scope or move the date.
- **Simpler?** Look for a smaller scope, an existing tool or a process change that reaches the same metric. If one does, propose it first.
- Check both before the requirement approval, and again before the design approval.
- **Bold** only what a reviewer must check, at most two keywords per line.
- **Fold** only what a reviewer can skip and still approve. If unsure, don't fold. Drop empty folds.
- **Phases:** drop those that don't apply from both the RACI and the Timeline; overlap what can run in parallel.
- **Tasks:** riskiest first, at most a week each. Break down only the work before the next approval; the rest may still change.
- **Dates:** exact up to the next approval, a rough range after it. Update them after each approval. If the plan misses the deadline, propose cutting scope.
- **Risks:** at most five, worst first, each specific to this project: "vendor API caps at 100 req/s", not "delays". Each has one owner and a sign you can watch for. Test a high risk early, in the spike or the first tasks. Review weekly; once it happens, move it to Status as a blocker.
- **Changes:** changing anything already approved needs re-approval.
- **Status:** update weekly, newest on top. Report a slip as soon as it is known.

## Template

```markdown
# <Project>
**Lead:** <name> · **Status:** 🟢/🟡/🔴 · **Target:** <date, or range `est.`>
**Next approval:** <requirements / design / launch> by **<name>**, **<date>**

## 1. PR/FAQ
On <target>, <customer> can **<do what>**, so that **<benefit>**. Before, <pain>.
- Why now? **<reason>**
- Approach? **<choice, or "decided by spike">**, not <rejected option>, because <reason>
- Simpler option? **<option>**, not enough because <reason>
- Achievable? **<yes / only if…>**: <people, time, other teams>
- Out of scope? **<items>**
- Biggest risk? **<risk 1 from section 7>** → <plan>

<details>
<summary>More FAQ: <topics></summary>

- <question> <answer>

</details>

## 2. Stakeholders (RACI)
R = does it, A = owns the result (one per row), C = consulted before, I = told after

| Phase | <PM> | <eng lead> | <designer> | <engineers> | <QA / SRE> | <compliance> |
|---|---|---|---|---|---|---|
| Discovery: success metrics | **A**/R | C | I | I | I | I |
| Requirement gathering: scope | **A**/R | C | C | C | I | C |
| UX draft: user flow | **A** | C | R | C | I | I |
| Spike / PoC | I | **A** | I | R | I | I |
| Acceptance criteria | **A**/R | C | C | C | C | I |
| 🚦 Requirement approval | **A** | R | C | I | I | C |
| System design | C | **A** | C | R | C | C |
| 🚦 Design approval | I | **A** | I | R | C | C |
| Implementation | I | **A** | C | R | C | I |
| Testing | C | **A** | C | R | R | I |
| Compliance / security review | I | **A** | I | C | I | R |
| Launch readiness | I | **A** | I | R | R | I |
| 🚦 Launch approval | **A** | R | I | I | C | C |
| Rollout | I | **A** | I | R | R | I |
| Review | **A** | R | C | C | C | I |

## 3. Success Metrics
| Metric | Baseline | Target | Measured by (source, date) |
|---|---|---|---|
| Goal: <metric> | <now> | **<number>** | |
| Guardrail (must not get worse): <metric> | <now> | **<limit>** | |

## 4. User Flow and Acceptance Criteria
**User flow** (or "not applicable"): <start> → <step> → **<end result>** · If <failure>: <what the user sees> · <UX link>
**Technical detail:** <design doc link>

- [ ] <User> can **<do what>** <limit, only if agreed: "within 1 s", "up to 50 GB">
- [ ] When <important failure or edge case>, **<what the user sees>**

**Sections 1–4 agreed by:** <name, date> · <name, date>

## 5. Tasks
| # | Task | Owner | Estimate | Depends on | Done when |
|---|---|---|---|---|---|
| 1 | <task> | **<name>** | <days> | | |

<details>
<summary>Minor task notes: <task numbers></summary>

- **#1:** <subtasks, links>

</details>

## 6. Timeline
🚦 = needs approval before moving on

| Phase | Who does it | Dates | Done when |
|---|---|---|---|
| Discovery: success metrics | <PM> | <start–end> | Worth doing: goal and target drafted |
| Requirement gathering: scope | <PM> | <start–end> | In scope and out of scope drafted |
| UX draft: user flow | <designer> | <start–end> | User flow drafted, tested with users |
| Spike / PoC | <engineer> | <start–end> | **<top risk>** answered: go or no-go |
| Acceptance criteria | <PM> | <start–end> | Drafted from the scope and user flow |
| 🚦 Requirement approval | **<approver>** | **<date>** | **Success metrics, scope, user flow and acceptance criteria agreed in writing** by everyone named in section 4 |
| System design | <engineer> | <est. range> | Doc ready for review |
| 🚦 Design approval | **<approver>** | <est. range> | Achievable, no simpler design meets the targets, open questions closed |
| Implementation | <engineer> | <est. range> | Feature complete behind a flag |
| Testing | <QA / engineer> | <est. range> | Section 4 passes and **design doc targets met** (speed, load, uptime setup) |
| Compliance / security review | <reviewer> | <est. range> | Approved in writing, or "not applicable" confirmed by <name> |
| Launch readiness | <engineer / SRE> | <est. range> | Alerts and rollback tried; high risk: load and failover drill too |
| 🚦 Launch approval | **<approver>** | <est. range> | Testing, compliance and launch readiness all passed |
| Rollout | <engineer / SRE> | <est. range> | 1% → 10% → **100%** |
| Review | <lead> | <est. range> | Section 3 measured, lessons shared |

## 7. Risks
Level = likelihood × impact: 🔴 likely and moves the date, scope or a metric · 🟡 one of the two · 🟢 neither, just watch

| # | Risk: if <cause>, then <impact> | Level | Prevent (now) | If it happens | Warning sign | Owner |
|---|---|---|---|---|---|---|
| 1 | If **<cause>**, then <date, scope or metric hit> | 🔴/🟡/🟢 | <action, task # in section 5> | **<fallback>** | <signal, or "by <date>"> | **<name>** |

<details>
<summary>Closed or accepted risks: <topics></summary>

- **<risk>:** <closed because… / accepted by <name>, <date>>

</details>

## 8. Status
🟢 on track · 🟡 at risk, with a plan to recover · 🔴 will miss the date or scope, or needs a decision
**Escalate** to the A in section 2 when a blocker **could move a date** or the team can't solve it alone; 🔴 → right away

**<date> <🟢/🟡/🔴>** Done: <result> · Next: <result> · Blocked: **<what, who must act, by when>**

| Date | Decision | By | Why |
|---|---|---|---|
| <date> | **<decision>** | <name> | <reason> |
```
