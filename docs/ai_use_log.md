# AI-use log
One row per significant use. "Significant" = the output went into code, SQL, tests, the report or a decision.

| # | Date | Member | Tool | Task | Prompt (summary) | Accepted as is | Changed or rejected, and why | How we checked it |
|---|------|--------|------|------|------------------|----------------|------------------------------|-------------------|
| 1 | 2026-12-05 | Abhay Sharma | Copilot | Source contracts | Help define maintenance-ticket, shift-log, and sensor-reading contracts from the brief and machines example. | Partly | Reviewed and adjusted the YAML to reflect source formats, freshness, nullable fields, and known changes. | Parsed all contract YAML files and verified the four source names and required keys. |
| 2 | 2026-12-05 | Abhay Sharma | Copilot | Source validation | Help complete and debug `src/validate.py`, including source rules, sensor event IDs, Line C temperature units, and error exits. | Partly | Reviewed the rules against the brief and generated data; retained raw values and treated expected duplicates/late readings as warnings. | `py_compile`, `python pipeline.py validate`, `python pipeline.py check` (C5), and a synthetic invalid batch confirming exit code 1. |
