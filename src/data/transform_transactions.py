import os
from datetime import datetime, timedelta
import numpy as np
import pandas as pd

#Rutas base
BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
RAW_PATH = os.path.join(BASE_DIR,"data","raw","external","creditcard.csv")

PROCESSED_DIR = os.path.join(BASE_DIR, "data","processed")
OUTPUT_PARQUET = os.path.join(PROCESSED_DIR,"full_transactions.parquet")
OUTPUT_CSV = os.path.join(PROCESSED_DIR,"full_transactions.csv")
MODEL_PARQUET = os.path.join(PROCESSED_DIR,"model_transactions.parquet")
MODEL_CSV = os.path.join(PROCESSED_DIR,"model_transactions.csv")

def load_country_risk():
    path=os.path.join(BASE_DIR,"data","raw","auxiliar","country_risk.csv")
    df=pd.read_csv(path)
    return df

def generate_countries(n: int, rng: np.random.Generator, country_risk_df: pd.DataFrame) -> np.ndarray:
    countries = country_risk_df["country"].values
    risk_scores = country_risk_df["risk_score"].values
    #Normalizamos para usar risk_score como pesos
    weights = risk_scores/risk_scores.sum()
    return rng.choice(countries, size=n, p=weights)

def generate_channels(n:int, rng: np.random.Generator) -> np.ndarray:
    channels = np.array(["web","app","pos","atm"])
    probs = np.array([0.45,0.35,0.15,0.05])
    return rng.choice(channels,size=n,p=probs)

def generate_devices(n:int, rng:np.random.Generator) -> np.ndarray:
    devices=np.array(["android","ios","desktop","emulator"])
    probs=np.array([0.3,0.4,0.2,0.1])
    return rng.choice(devices, size=n, p=probs)

def generate_ip_addresses(countries:np.ndarray, rng: np.random.Generator) -> np.ndarray:
    ips = []
    for c in countries:
        if c in ("ES", "FR", "PT", "DE", "IT", "UK"):
            first_octet = rng.integers(80, 91)
        elif c == "US":
            first_octet = rng.integers(3, 51)
        else:
            first_octet = rng.integers(100, 201)

        ip = f"{first_octet}.{rng.integers(0, 256)}.{rng.integers(0, 256)}.{rng.integers(0, 256)}"
        ips.append(ip)

    return np.array(ips)

def main():
    os.makedirs(PROCESSED_DIR, exist_ok=True)
    df = pd.read_csv(RAW_PATH)
    print("Dataset original con filas: ", len(df))
    country_risk_df = load_country_risk()
    print("Dataset de riesgo de país cargado con filas: ", len(country_risk_df))

    rng = np.random.default_rng(42)
    n=len(df)

    df["transaction_id"] = [f"TX-{i:07d}" for i in range(n)]
    df["customer_id"] = rng.integers(1, 1000000, size=n)
    df["merchant_id"] = rng.integers(1, 5000, size=n)
    countries = generate_countries(n,rng,country_risk_df)
    df["country"] = countries
    df["channel"] = generate_channels(n,rng)
    df["device_type"] = generate_devices(n, rng)
    df["ip_address"] = generate_ip_addresses(countries,rng)
    base_datetime=datetime(2023,1,1)
    df["timestamp"] = df["Time"].apply(
        lambda t: base_datetime + timedelta(seconds=float(t))
    )
    df = df.rename(columns={"Class": "is_fraud"})
    df = df.merge(country_risk_df, on="country", how="left")

    cols = ["transaction_id", "timestamp", "customer_id", "Amount","merchant_id",
                  "country", "aml_risk_level","risk_score","channel","device_type","ip_address","is_fraud"]
    df_final = df[cols]

    df_modelo = df[["risk_score","aml_risk_level","Amount","channel","device_type","country","is_fraud"]].copy()

    print("\nEjemplo de filas trandformadas: ", df_final.head())
    df_final.to_parquet(OUTPUT_PARQUET, index=False)
    df_final.to_csv(OUTPUT_CSV, index=False)

    df_modelo.to_parquet(MODEL_PARQUET, index=False)
    df_modelo.to_csv(MODEL_CSV,index=False)

if __name__ == "__main__":
    main()