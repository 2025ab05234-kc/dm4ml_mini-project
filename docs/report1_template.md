# Report 1 - Data layer (Milestone 1)
Team ID: ____  Domain: Manufacturing (TorqueWorks)  Commit hash: ____  Scorecard date: ____
Maximum 8 pages excluding appendices. Keep every heading; a missing heading scores zero on that rubric line.

## 1. Project charter (half a page)
Business question in your own words, who acts on the prediction, the success measure you will report,
and what is out of scope.

## 2. Architecture and storage choices (1 page)
One diagram from sources to the curated layer. Your choice of storage layers (raw, staging, marts) and why.
**Format comparison:** the size and read time you measured for at least three formats (for example CSV, Parquet,
JSON lines) on the same data, and the format you chose.

## 3. Data contracts (1 page + the YAML files in /contracts)
For each of the four sources: owner, delivery, freshness and the three most important quality rules.

## 4. Ingestion (1.5 pages)
How each source is loaded incrementally and why a re-run adds no rows. Include the console output of two
consecutive runs. Explain how you handle API paging, the 503 errors, late and duplicate sensor events.

## 5. Data quality (1.5 pages)
Profiling summary (row counts, missing values, ranges per source). Your rules with severity and why.
Results on your sources, and on the hidden bad batch once released: which rules fired and what that tells you.

## 6. Client inbox responses (half a page each)
For inbox events 1 and 2: what changed, how you detected it, what you changed, and the evidence.

## 7. Decisions (half a page)
At least three decisions as: decision, options considered, why, trade-off.

## Appendix A - Scorecard (paste scorecard.json or a screenshot)
## Appendix B - AI-use log (template in docs/ai_use_log.md)
