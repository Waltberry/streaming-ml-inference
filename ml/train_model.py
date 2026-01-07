import os
import pandas as pd
import mlflow
import mlflow.sklearn

from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score
from sklearn.ensemble import RandomForestClassifier

MLFLOW_URI = "http://localhost:5000"
EXPERIMENT = "streaming_fraud_demo"

def main():
    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment(EXPERIMENT)

    # tiny synthetic offline dataset
    n = 5000
    df = pd.DataFrame({
        "amount": pd.Series(range(n)).sample(frac=1).values % 500 + 1,
        "is_international": (pd.Series(range(n)) % 3 == 0).astype(int),
        "tx_per_user_1m": (pd.Series(range(n)) % 20) + 1,
    })
    df["label"] = ((df["amount"] > 250) & (df["is_international"] == 1) & (df["tx_per_user_1m"] > 10)).astype(int)

    X = df[["amount", "is_international", "tx_per_user_1m"]]
    y = df["label"]

    Xtr, Xte, ytr, yte = train_test_split(X, y, test_size=0.25, random_state=42, stratify=y)

    with mlflow.start_run() as run:
        model = RandomForestClassifier(n_estimators=150, random_state=42)
        model.fit(Xtr, ytr)

        proba = model.predict_proba(Xte)[:, 1]
        auc = roc_auc_score(yte, proba)

        mlflow.log_metric("auc", auc)
        mlflow.sklearn.log_model(model, artifact_path="model")

        print("Run ID:", run.info.run_id)
        print("AUC:", auc)

if __name__ == "__main__":
    main()
