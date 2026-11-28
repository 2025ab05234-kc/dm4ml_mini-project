# TorqueWorks predictive maintenance - DM4ML mini project starter

Starter repository for the **manufacturing domain** of the DM4ML (DSE ZG529 / AIML ZG529) mini project.
Read the student brief first; this file is the quick reference.

## Setup (Windows, macOS or Linux)

You need **Python 3.11, 3.12 or 3.13** and **git**. Check with `python --version` (macOS/Linux: `python3 --version`).
Get Python from python.org if needed; on Windows tick "Add python.exe to PATH" in the installer.

1. Create your team repo from this folder, clone it, and open a terminal in it.
2. Put your team ID in `team.toml` (for example `team_id = "MFG-07"`) and fill in the five roles.
3. Create and activate a virtual environment, then install the pinned packages:

   Windows (PowerShell or Command Prompt)

       python -m venv .venv
       .venv\Scripts\activate
       python -m pip install --upgrade pip
       python -m pip install -r requirements.txt

   macOS / Linux

       python3 -m venv .venv
       source .venv/bin/activate
       python -m pip install --upgrade pip
       python -m pip install -r requirements.txt

   PowerShell refuses to run `activate`? Run once:
   `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`, then try again.
4. `python pipeline.py generate` - writes your team's data to `data/sources/`.

Activate the environment (step 3, second line) every time you open a new terminal; the prompt then starts
with `(.venv)`.

No admin rights on your laptop? Open the repo in **GitHub Codespaces** (Code -> Codespaces -> Create);
the packages install automatically.

## Commands (virtual environment active)

| Command | What it does | Owner |
|---|---|---|
| `python pipeline.py generate [--until DATE] [--inbox N]` | create your source data | everyone |
| `python pipeline.py api` | run the mock maintenance API in the foreground | data engineer |
| `python pipeline.py ingest` | load the four sources into `raw.*` | data engineer |
| `python pipeline.py validate [--batch DIR]` | data quality rules | data quality engineer |
| `python pipeline.py transform` | `dbt build` (models + tests) | analytics engineer |
| `python pipeline.py features` | build `features.training_set` | ML engineer |
| `python pipeline.py train` | tracked experiments, champion alias | ML engineer |
| `python pipeline.py all` | ingest -> validate -> transform -> features -> train | DataOps engineer |
| `python pipeline.py check` | self-check, writes `scorecard.json` | DataOps engineer |

## What is provided and what you build

| Path | Status |
|---|---|
| `generator/`, `selfcheck/`, `pipeline.py`, `src/common.py` | provided - do not edit |
| `requirements.txt` | pinned packages - change only with your TA's agreement |
| `src/ingest.py` | machines worked example; you write tickets, shift logs, sensor readings |
| `src/validate.py` | one example rule and the report format; you write the rest |
| `transform/` | dbt project with `stg_machines` as an example; you add staging, marts and tests |
| `src/features.py`, `src/train.py` | required output shape and a baseline run; you build the real thing |
| `contracts/machines.yml` | example contract; you write the other three |
| `orchestration/flow.py` | Prefect skeleton (`requirements-orchestration.txt`); you add the schedule and backfill |
| `docs/` | report, AI-use log, contribution sheet and video templates |
| `.github/workflows/ci.yml` | runs everything on Windows and Linux on each push |

Browse results: `mlflow ui --backend-store-uri sqlite:///mlflow.db` (then open http://127.0.0.1:5000) and
`dbt docs generate --project-dir transform --profiles-dir transform`.
