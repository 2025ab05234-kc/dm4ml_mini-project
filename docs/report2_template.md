# Report 2 - Full pipeline (Final)
Team ID: ____  Commit tag: ____  CI run link: ____  Scorecard date: ____
Maximum 10 pages excluding appendices. Keep every heading.

## 1. What changed since Milestone 1 (half a page)
Feedback received and how you closed it.

## 2. Transformations and lineage (1.5 pages)
Your dbt models (staging, marts), what each one fixes, the tests on them, and a lineage graph
(`dbt docs generate --project-dir transform --profiles-dir transform`).

## 3. Orchestration and backfill (1 page)
Your flow, schedule and retries. Evidence of one retried failure and of a backfill for a past date range.

## 4. Features and point-in-time correctness (1.5 pages)
Each feature with its time window and source. How you guarantee no future data enters a row.
**The trap:** any column you found that is known only after a breakdown, how you found it, and what you did.

## 5. Experiments and model registry (2 pages)
Your hypotheses, the runs that tested them, a comparison table (out-of-time test period), and the promotion
note for your champion: what it is, the evidence, the risk.

## 6. Spot the AI bug (half a page)
The two bugs, your fix, and why an AI assistant produced them.

## 7. Client inbox 3 (half a page)
How you ingested the re-delivered readings and rebuilt what depended on them.

## 8. Reflection (half a page)
One thing that went wrong, one thing you would design differently.

## Appendix A - Scorecard and CI result
## Appendix B - AI-use log
