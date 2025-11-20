import os
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import OneHotEncoder
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.metrics import classification_report, roc_auc_score
import joblib

#Rutas base
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
DATA_PATH = os.path.join(BASE_DIR,"data","processed","model_transactions.parquet")
MODELS_DIR = os.path.join(BASE_DIR,"models")
MODEL_PATH = os.path.join(MODELS_DIR, "baseline_risk_model.pkl")

def main():
    df = pd.read_parquet(DATA_PATH)

    feature_cols = ["risk_score","aml_risk_level","Amount","channel","device_type","country"]
    target_col = "is_fraud"

    missing = [c for c in feature_cols + [target_col] if c not in df.columns]
    if missing:
        raise ValueError(f"Faltan columnas en el dataset: {missing}")

    X = df[feature_cols].copy()
    Y = df[target_col].astype(int)

    X_train, X_test, y_train, y_test = train_test_split(
        X, Y, test_size=0.2, random_state=42, stratify=Y
    )

    numeric_features = ["risk_score","Amount"]
    categorical_features = ["aml_risk_level","channel","device_type","country"]

    preprocessor=ColumnTransformer(
        transformers=[
            ("num","passthrough", numeric_features),
            ("cat", OneHotEncoder(handle_unknown="ignore"), categorical_features)
        ]
    )

# Modelo sencillo: regresión logística con balanceo
    clf = LogisticRegression(max_iter=1000,class_weight="balanced")

    model = Pipeline(
        steps=[
            ("preprocess",preprocessor),
            ("clf",clf)
        ]
    )

    model.fit(X_train, y_train)

    y_pred = model.predict(X_test)
    y_proba = model.predict_proba(X_test)[:,1]
    print("\nClassification report:")
    print(classification_report(y_test, y_pred, digits=4))

    try:
        roc = roc_auc_score(y_test,y_proba)
        print(f"ROC-AUC: {roc:.4f}")
    except ValueError:
        print("No se pudo calcular ROC-AUC")

    joblib.dump(model, MODEL_PATH)
    print(f"Modelo guardado en: {MODEL_PATH}")


if __name__ == "__main__":
    main()