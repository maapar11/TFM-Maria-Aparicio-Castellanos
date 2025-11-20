import json, os, time

import pandas as pd
from kafka import KafkaProducer
import random

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
DATA_PATH = os.path.join(BASE_DIR,"data","processed","full_transactions.parquet")

KAFKA_BOOTSTRAP_SERVERS = "kafka:9092"
KAFKA_TOPIC = "transactions"

def create_producer():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer = lambda v: json.dumps(v).encode("utf-8"),
        key_serializer = lambda v: v.encode("utf-8") if v is not None else None
    )
    return producer

def load_transactions(limit:int) -> pd.DataFrame:
    if not os.path.exists(DATA_PATH):
        raise FileNotFoundError(f"No se encontró el fichero de transacciones:{DATA_PATH}")

    df = pd.read_parquet(DATA_PATH)

    if limit is not None:
        df = df.head(limit)

    return df

def row_to_message(row: pd.Series) -> dict:
    original_is_fraud = int(row["is_fraud"])
    amount = float(row["Amount"])
    risk_score = float(row["risk_score"])
    aml_risk_level = str(row["aml_risk_level"])

    if random.random() < 0.05:
        amount = amount*random.uniform(5,20)
        risk_score = max(risk_score, random.uniform(0.4,0.9))
        aml_risk_level = "high"

    new_is_fraud = original_is_fraud

    if original_is_fraud == 0:

        prob = 0.02
        if amount > 2000:
            prob += 0.03
        if amount > 10000:
            prob += 0.08

        if risk_score > 0.3:
            prob += 0.05
        elif risk_score > 0.6:
            prob += 0.1

        if aml_risk_level == "high":
            prob += 0.04

        if random.random() < prob:
            new_is_fraud = 1
        else:
            new_is_fraud = 0

    if original_is_fraud == 0 and new_is_fraud == 1:
        risk_score = max(risk_score, random.uniform(0.6, 0.98))
        aml_risk_level = "high"

    msg = {
        "transaction_id": row["transaction_id"],
        "timestamp": row["timestamp"].isoformat() if hasattr(row["timestamp"],"isoformat") else str(row["timestamp"]),
        "customer_id": int(row["customer_id"]),
        "amount": amount,
        "merchant_id": int(row["merchant_id"]),
        "country": row["country"],
        "aml_risk_level": aml_risk_level,
        "risk_score": risk_score,
        "channel": row["channel"],
        "device_type": row["device_type"],
        "ip_address": row["ip_address"],
        "is_fraud": int(row["is_fraud"])
    }
    return msg

def main():
    batch_limit = None #limite de mensajes
    delay_seconds = 0.1 # tiempo entre mensajes

    df = load_transactions(limit=batch_limit)
    producer = create_producer()

    sent=0
    try:
        for _, row in df.iterrows():
            msg = row_to_message(row)
            key=msg["transaction_id"]

            producer.send(KAFKA_TOPIC, key=key, value=msg)
            sent +=1

            if delay_seconds>0:
                time.sleep(delay_seconds)

            if sent % 1000 == 0:
                print(f"{sent} mensajes enviados")
        producer.flush()
        print(f"\nSimulación finalizada. Total mensajes enviados: {sent}")
    finally:
        producer.close()

if __name__ == "__main__":
    main()


