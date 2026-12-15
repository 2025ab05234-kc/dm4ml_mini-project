"""Training and experiment tracking with MLflow.                                  Owner: ML engineer

Four tracked runs, each testing one idea, evaluated OUT-OF-TIME (train < SPLIT_DATE <= test).
The run with the best test PR-AUC is registered as MODEL_NAME and given the alias "champion".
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
import pandas as pd  # noqa: E402
from mlflow import MlflowClient  # noqa: E402
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier  # noqa: E402
from sklearn.impute import SimpleImputer  # noqa: E402
from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.metrics import average_precision_score, roc_auc_score  # noqa: E402
from sklearn.pipeline import make_pipeline  # noqa: E402
from sklearn.preprocessing import StandardScaler  # noqa: E402

from src.common import EXPERIMENT, MLFLOW_URI, MODEL_NAME, TRAINING_SET, connect  # noqa: E402

SEED = 42
SPLIT_DATE = "2026-05-01"   # train on snapshots before this date, test on snapshots from this date
NON_FEATURES = ("machine_id", "snapshot_date", "snapshot_ts", "features_asof_ts", "label_fail_7d")
SENSOR_PREFIXES = ("vib_", "temp_", "load_", "rpm_", "n_readings")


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

    df = pd.get_dummies(df, columns=["line", "machine_type", "criticality"], dtype=int)
    all_features = [c for c in df.columns if c not in NON_FEATURES and df[c].dtype.kind in "biuf"]
    sensor_only = [c for c in all_features if c.startswith(SENSOR_PREFIXES)]

    train = df[df["snapshot_date"].astype(str) < SPLIT_DATE]
    test = df[df["snapshot_date"].astype(str) >= SPLIT_DATE]
    if not all_features or train["label_fail_7d"].nunique() < 2 or test["label_fail_7d"].nunique() < 2:
        raise SystemExit("Build a real training set first (python pipeline.py features).")

    experiments = [
        dict(name="baseline-logreg", features=all_features,
             hypothesis="baseline: a linear model on all point-in-time features",
             model=make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                                 LogisticRegression(max_iter=2000, class_weight="balanced", random_state=SEED))),
        dict(name="hgb-all", features=all_features,
             hypothesis="non-linear interactions (wear builds up non-linearly) beat the linear baseline",
             model=make_pipeline(SimpleImputer(strategy="median"),
                                 HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05,
                                                                class_weight="balanced", random_state=SEED))),
        dict(name="hgb-sensor-only", features=sensor_only,
             hypothesis="ablation: shift-log and history features add signal beyond the sensors alone",
             model=make_pipeline(SimpleImputer(strategy="median"),
                                 HistGradientBoostingClassifier(max_iter=200, learning_rate=0.05,
                                                                class_weight="balanced", random_state=SEED))),
        dict(name="rf-all", features=all_features,
             hypothesis="a bagged ensemble is more robust to noisy sensors than boosting",
             model=make_pipeline(SimpleImputer(strategy="median"),
                                 RandomForestClassifier(n_estimators=300, min_samples_leaf=5, n_jobs=-1,
                                                        class_weight="balanced_subsample", random_state=SEED))),
    ]

    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment(EXPERIMENT)
    best = None
    for exp in experiments:
        with mlflow.start_run(run_name=exp["name"]) as run:
            mlflow.set_tags({"git_commit": git_commit(), "data_version": data_version,
                             "hypothesis": exp["hypothesis"], "seed": SEED})
            mlflow.log_params({"model": exp["name"], "seed": SEED, "split_date": SPLIT_DATE,
                               "n_features": len(exp["features"]), "features": ",".join(exp["features"])[:5000]})
            exp["model"].fit(train[exp["features"]], train["label_fail_7d"])
            p = exp["model"].predict_proba(test[exp["features"]])[:, 1]
            metrics = {"test_roc_auc": roc_auc_score(test["label_fail_7d"], p),
                       "test_pr_auc": average_precision_score(test["label_fail_7d"], p),
                       "test_positive_rate": float(test["label_fail_7d"].mean())}
            mlflow.log_metrics(metrics)
            mlflow.sklearn.log_model(exp["model"], name="model", serialization_format="cloudpickle")
            print(exp["name"], {k: round(v, 3) for k, v in metrics.items()})
            if best is None or metrics["test_pr_auc"] > best[1]:
                best = (run.info.run_id, metrics["test_pr_auc"], exp["name"])

    run_id, pr_auc, name = best
    mv = mlflow.register_model(f"runs:/{run_id}/model", MODEL_NAME)
    MlflowClient().set_registered_model_alias(MODEL_NAME, "champion", mv.version)
    print(f"champion: {name} (PR-AUC {pr_auc:.3f}) -> {MODEL_NAME} version {mv.version}")


if __name__ == "__main__":
    main()
