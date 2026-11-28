"""Training and experiment tracking with MLflow.                                  Owner: ML engineer

Required (scorecard C12-C13):
  * every run is logged to the MLflow experiment "torqueworks-failure" in ./mlflow.db
  * every run carries tags git_commit and data_version, and a seed (param or tag)
  * at least 3 finished runs that test different ideas (write the hypothesis as a tag before you run)
  * the model you promote is registered as "torqueworks-failure-model" with the alias "champion"
  * evaluate on an OUT-OF-TIME test period (later snapshot dates than training), not a random split

The baseline below is a complete example of one tracked run. Extend it; do not just copy it three times.
See your experiments with:  mlflow ui --backend-store-uri sqlite:///mlflow.db   (virtual environment active)
Run with:  python pipeline.py train
"""
from __future__ import annotations

import hashlib
import logging
import os
import subprocess
import warnings

os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")
warnings.filterwarnings("ignore")
logging.getLogger("mlflow").setLevel(logging.ERROR)

import mlflow  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.metrics import average_precision_score, roc_auc_score  # noqa: E402

from src.common import EXPERIMENT, MLFLOW_URI, MODEL_NAME, TRAINING_SET, connect  # noqa: E402,F401

SEED = 42
SPLIT_DATE = "2026-05-01"   # train on snapshots before this date, test on snapshots from this date


def git_commit() -> str:
    try:
        return subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                              check=True).stdout.strip()
    except Exception:
        return "no-git"


def main() -> None:
    con = connect(read_only=True)
    df = con.execute(f"SELECT * FROM {TRAINING_SET} ORDER BY snapshot_date, machine_id").df()
    con.close()
    data_version = hashlib.sha256(df.to_csv(index=False).encode()).hexdigest()[:12]

    features = [c for c in df.columns if c not in ("machine_id", "snapshot_date", "snapshot_ts",
                                                    "features_asof_ts", "label_fail_7d")
                and df[c].dtype.kind in "biuf"]
    train = df[df["snapshot_date"].astype(str) < SPLIT_DATE]
    test = df[df["snapshot_date"].astype(str) >= SPLIT_DATE]
    if not features or train["label_fail_7d"].nunique() < 2 or test["label_fail_7d"].nunique() < 2:
        raise SystemExit("Build a real training set first (python pipeline.py features).")

    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment(EXPERIMENT)
    with mlflow.start_run(run_name="baseline-logreg"):
        mlflow.set_tags({"git_commit": git_commit(), "data_version": data_version,
                         "hypothesis": "baseline: a linear model on the numeric features"})
        mlflow.log_params({"model": "logistic_regression", "seed": SEED, "split_date": SPLIT_DATE,
                           "features": ",".join(features)})
        model = LogisticRegression(max_iter=2000, class_weight="balanced", random_state=SEED)
        model.fit(train[features].fillna(0), train["label_fail_7d"])
        p = model.predict_proba(test[features].fillna(0))[:, 1]
        metrics = {"test_roc_auc": roc_auc_score(test["label_fail_7d"], p),
                   "test_pr_auc": average_precision_score(test["label_fail_7d"], p)}
        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(model, name="model", serialization_format="cloudpickle")
        print("baseline", {k: round(v, 3) for k, v in metrics.items()})
    # TODO: more experiments, register the model you choose as MODEL_NAME and set its "champion" alias
    #       (mlflow.register_model(...) and MlflowClient().set_registered_model_alias(...))


if __name__ == "__main__":
    main()
