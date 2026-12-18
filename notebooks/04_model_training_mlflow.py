import mlflow
import mlflow.sklearn
from mlflow.tracking import MlflowClient
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score, roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

print("--- ETAPA 04: TREINAMENTO E REGISTRO DE MODELO NO MLFLOW ---")

# 1. Carregar Gold Features
df_features = spark.read.table("catalog_fin.fintech_db.gold_credit_features")

feature_cols = [
    "idade",
    "renda_tratada",
    "media_atraso_ultimas_propostas",
    "total_credito_ativo",
    "comprometimento_renda",
]
target_col = "target_default"

pdf = df_features.select(feature_cols + [target_col]).dropna().toPandas()

X = pdf[feature_cols]
y = pdf[target_col]

X_train, X_test, y_train, y_test = train_test_split(
    X, y, test_size=0.25, random_state=42, stratify=y if y.nunique() > 1 else None
)

# 2. Configurar experimento MLflow
mlflow.set_experiment("/Shared/fintech_credit_scoring")
model_name = "credit_scoring_model"

with mlflow.start_run(run_name="logistic_regression_credit_v1") as run:
    pipeline = Pipeline([
        ("scaler", StandardScaler()),
        ("clf", LogisticRegression(max_iter=500, random_state=42)),
    ])

    pipeline.fit(X_train, y_train)

    y_pred = pipeline.predict(X_test)
    y_proba = pipeline.predict_proba(X_test)[:, 1]

    acc = accuracy_score(y_test, y_pred)
    f1 = f1_score(y_test, y_pred, zero_division=0)
    auc = roc_auc_score(y_test, y_proba) if y_test.nunique() > 1 else 0.5

    # Log de parâmetros e métricas
    mlflow.log_param("model_type", "LogisticRegression")
    mlflow.log_param("features", ",".join(feature_cols))
    mlflow.log_metric("accuracy", acc)
    mlflow.log_metric("f1_score", f1)
    mlflow.log_metric("roc_auc", auc)

    # Registra o modelo no MLflow Model Registry
    mlflow.sklearn.log_model(
        sk_model=pipeline,
        artifact_path="model",
        registered_model_name=model_name,
    )

    print(f"Run ID: {run.info.run_id} | AUC: {auc:.4f} | F1: {f1:.4f} | Acc: {acc:.4f}")

# 3. Promover a última versão registrada para Production (consumida no Notebook 05)
client = MlflowClient()
latest_versions = client.search_model_versions(f"name='{model_name}'")
latest_version = max(int(mv.version) for mv in latest_versions)

client.transition_model_version_stage(
    name=model_name,
    version=str(latest_version),
    stage="Production",
    archive_existing_versions=True,
)
print(f"Modelo '{model_name}' v{latest_version} promovido para Production!")
