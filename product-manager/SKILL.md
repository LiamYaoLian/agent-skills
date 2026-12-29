---
name: product-manager
description: Decide whether a product or feature is worth building, and shape it so it makes money and is hard to copy. Use when the user asks to evaluate a product idea, find a business model, set pricing, build a moat, or prioritize a roadmap. Not for writing a PRD or a project plan.
---

# Product Manager

Fill in the template: phrases, not paragraphs, one page at most. Ask for missing facts in one go, then proceed. Never invent numbers: mark each as **fact** (with source) or **guess**.

Work in this order:
- **Disproved** (evidence says no): stop. Propose a change that fixes it, or say don't build.
- **Unknown** (no evidence yet): mark it as a guess and continue. The riskiest guess becomes the first test. While a guess could still flip the verdict, say "test first", not "build".

## 1. Will someone pay?
- **Name the payer**, not only the user: a specific role in a specific situation, not "small businesses".
- **Pain:** what goes wrong, how often, and what it costs them. What counts as strong enough depends on the payer:
  - **Consumer:** frequent or urgent, and it hurts their own life. Usually easiest to sell first: costs them money or income, harms health, wastes time, causes stress. A strong want (fun, status, belonging) counts too. What they already spend on it matters more than this order; compare the price with that.
  - **Small business:** lost sales, cash flow or the owner's own hours. The owner decides fast, but needs to see the payoff within weeks and set it up without help.
  - **Enterprise:** revenue, cost or risk (compliance, security, outages) big enough that someone with a budget is judged on it. Rare but very costly counts. Name the user, the budget owner and who can block it (security, legal, procurement).
- **Today's alternative:** what they use now, including a spreadsheet or nothing, and **why it can't fix the pain**. "Ours is nicer" is not a reason. If it is good enough, or could easily be made so, stop here.
- **Worth switching:** the gain must clearly beat the cost of moving (data, training, habit, risk).
- **Evidence, strongest first:** paid > signed or pre-ordered > changed behavior > said they would. "They liked it" is not evidence.
- **Why now, why us:** what changed recently (technology, cost, law, habits) that makes this possible, and what we have that others don't (channel, expertise, data). If nothing, find out why earlier attempts failed.

## 2. Does it make money?
- **Charge for what grows with the customer's value** (e.g. orders processed). Price from the value they get, not from cost.
- **Gross profit per customer** = price − cost to serve (hosting, AI calls, support, payment fees). Check the heaviest users too: a flat price can lose money on them.
- **Payback** = cost to acquire a customer ÷ monthly gross profit per customer. It must be well short of how long customers stay, and short enough for the cash available.
- **Channel:** name the first one, and why the price can afford it. A $10/month product can't pay for a sales team.
- **Retention:** the people using it must benefit too, not only the payer, or it won't be renewed. Pick an early signal, e.g. share still active in week 4.
- **Big enough:** payers we can reach × yearly price × realistic share. Compare with the revenue goal; ask for the goal if unknown.

## 3. What stops a copycat?
Test: **a well-funded competitor copies every feature in six months. Why do customers still stay?**

| Moat | Real only if |
|---|---|
| Network effects | each new user makes it more valuable to the others |
| Switching costs | leaving means losing history, integrations or workflow, not just a hassle to cancel |
| Proprietary data | others can't get it, and more of it visibly improves the product |
| Scale | unit cost drops with volume, below what a smaller rival can reach |
| Counter-positioning | the incumbent would hurt its own business by copying |
| Exclusive resource | a license, patent, contract or supply that others can't get |
| Brand | customers pay more for the same thing; takes years |

- **Not moats:** features, being first, better UX, "we use AI", working hard.
- **Dependencies:** which supplier or platform (AI model vendor, app store, marketplace) could raise prices, cut access, or build this in? Name the fallback. If there is none, treat it as a top risk.
- A new product rarely has a moat yet. Pick **one**, two at most, and name the **loop** that builds it: normal use → <asset grows> → product gets better → more use.
- Put that loop in the first version if it is cheap. Data not captured from day one is lost.
- Keep customers by being worth staying for: no hidden cancellation, no blocked data export.

## 4. What to build first?
- **Riskiest guess first:** the one that kills the idea if wrong, usually "will they pay". Test it without building if possible: pre-sale, manual service, landing page with a price.
- **Then test staying:** paying once doesn't prove they will renew. Check the retention signal before spending on growth.
- Set the pass and stop numbers **before** the test.
- **Each roadmap item** must raise revenue, retention or the moat, lower cost, or be required (legal, security, a basic buyers expect). Otherwise cut it. Between similar items, prefer the one that also feeds the moat.

## Template

```markdown
# <Product or feature>
**Verdict:** build / test first / change / don't build, because **<reason>**
**Biggest unknown:** <guess that would flip the verdict>

**Payer:** <consumer / small business / enterprise> · <role + situation> · <enterprise: who can block it>
**Pain:** <what goes wrong> · <how often> · <cost to them>
**Today they use:** <alternative>, not enough because **<reason>**
**We win on:** <one thing>, worth switching because <gain vs. cost of moving>
**Evidence:** <strongest so far>
**Why now:** <what changed> · **Why us:** <advantage>

| Money | Value | Fact (source) / guess |
|---|---|---|
| Price, charged per | | |
| Gross profit per customer / month | | |
| Cost to acquire, first channel | | |
| Payback vs. how long they stay | | |
| Early retention signal | | |
| Reachable payers × yearly price × share, vs. goal | | |

**Moat:** <type> · **Loop:** <use → asset → better product → more use>
**If copied in six months:** <why customers stay>
**Depends on:** <supplier or platform> → <fallback>

**First test:** <what>, by <date> · **Pass:** <number> · **Stop:** <number>
**Build:** 1. <item> → <revenue / retention / moat / cost / required>
**Not building:** <item>, because <reason>
```

For a single feature in an existing product, keep only the verdict, the roadmap reason, the effect on money and moat, and the first test.
