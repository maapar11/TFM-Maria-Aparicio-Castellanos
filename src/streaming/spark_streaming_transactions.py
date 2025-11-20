import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType,StructField,StringType,IntegerType,DoubleType

from pymongo import MongoClient
import psycopg2

MONGO_URI = "mongodb://mongodb:27017"
MONGO_DB = "frauddb"
MONGO_COLLECTION = "transactions_stream"

PG_HOST = "postgres"
PG_PORT = 5432
PG_DB = "frauddb"
PG_USER = "frauduser"
PG_PASSWORD = "fraudpass"

MODEL_VERSION = "v1.0"

def write_batch_to_sinks(batch_df, batch_id: int):
    if batch_df.rdd.isEmpty():
        return

    pdf=batch_df.toPandas()
    try:
        mongo_client = MongoClient(MONGO_URI)
        mongo_coll = mongo_client[MONGO_DB][MONGO_COLLECTION]

        records = pdf.to_dict("records")
        if records:
            mongo_coll.insert_many(records)
    except Exception as e:
        print(f"[MongoDB] Error en batch {batch_id}: {e}")
    finally:
        try:
            mongo_client.close()
        except Exception:
            pass

    summary_rows = []
    for _, row in pdf.iterrows():
        summary_rows.append(
            (
                row.get("transaction_id"),
                row.get("timestamp"),
                float(row.get("amount",0.0)),
                row.get("country"),
                row.get("channel"),
                row.get("aml_risk_level"),
                float(row.get("risk_score",0.0)),
                int(row.get("is_fraud",0)),
                MODEL_VERSION
            )
        )
    if not summary_rows:
        return

    create_table_sql = """
        CREATE TABLE IF NOT EXISTS transaction_summary (
            id              SERIAL PRIMARY KEY,
            transaction_id  VARCHAR(100),
            event_time      TIMESTAMP,
            amount          NUMERIC(18, 2),
            country         VARCHAR(10),
            channel         VARCHAR(50),
            aml_risk_level  VARCHAR(50),
            risk_score      NUMERIC(10, 4),
            is_fraud        SMALLINT,
            model_version   VARCHAR(20)
        );
        """
    insert_sql = """
    INSERT INTO transaction_summary (
        transaction_id, event_time, amount, country,
        channel, aml_risk_level, risk_score, is_fraud, model_version
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s);
    """
    try:
        conn = psycopg2.connect(
            dbname=PG_DB,
            user=PG_USER,
            password=PG_PASSWORD,
            host=PG_HOST,
            port=PG_PORT
        )
        cur = conn.cursor()

        cur.execute(create_table_sql)
        conn.commit()
        cur.executemany(insert_sql, summary_rows)
        conn.commit()
    except Exception as e:
        print(f"[PostrgreSQL] Error en el batch {batch_id}: {e}")
    finally:
        try:
            cur.close()
            conn.close()
        except Exception:
            pass


def create_session() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("FraudStreamingTransactions")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark

def get_transactions_schema() -> StructType:
    schema = StructType(
        [
            StructField("transaction_id", StringType(),False),
            StructField("timestamp", StringType(),False),
            StructField("customer_id", IntegerType(),True),
            StructField("amount", DoubleType(),True),
            StructField("merchant_id", IntegerType(),True),
            StructField("country", StringType(),True),
            StructField("aml_risk_level", StringType(),True),
            StructField("risk_score", DoubleType(),True),
            StructField("channel", StringType(),True),
            StructField("device_type", StringType(),True),
            StructField("ip_address", StringType(),True),
            StructField("is_fraud", IntegerType(),True)
        ]
    )
    return schema

def main():

    spark = create_session()
    print("Sesión creada desde kafka")
    schema = get_transactions_schema()
    print("Esquema generado")

    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "transactions")
        .option("startingOffsets","earliest")
        .load()
    )

    df_raw = df_kafka.selectExpr("CAST(value as STRING) as json_str")

    df_parsed = (
        df_raw
        .select(F.from_json(F.col("json_str"), schema).alias("data"))
        .select("data.*")
    )

    df_final = (df_parsed
                .withColumn("original_timestamp", F.to_timestamp(F.col("timestamp")))
                .withColumn("event_time",F.current_timestamp())
                .withColumn("timestamp",F.col("event_time"))

                )
    query = (
        df_final.writeStream
        .outputMode("append")
        .foreachBatch(write_batch_to_sinks)
        .option("checkpointLocation","/tmp/checkpoints/transactions_to_mongo_pg")
        .start()
    )

    query.awaitTermination()

if __name__ == "__main__":
    main()