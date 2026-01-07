import os
import mlflow
import mlflow.sklearn

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, avg, count, expr
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

BROKER = "redpanda:9092"
IN_TOPIC = "transactions"

MLFLOW_TRACKING_URI = "http://mlflow:5000"
EXPERIMENT = "streaming_fraud_demo"

schema = StructType([
    StructField("event_time", StringType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("amount", DoubleType(), True),
    StructField("merchant", StringType(), True),
    StructField("country", StringType(), True),
    StructField("device", StringType(), True),
    StructField("is_international", IntegerType(), True),
    StructField("label", IntegerType(), True),
])

def load_latest_model():
    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    client = mlflow.tracking.MlflowClient()
    exp = client.get_experiment_by_name(EXPERIMENT)
    if exp is None:
        raise RuntimeError(f"MLflow experiment '{EXPERIMENT}' not found. Train model first.")

    runs = client.search_runs([exp.experiment_id], order_by=["attributes.start_time DESC"], max_results=1)
    if not runs:
        raise RuntimeError("No MLflow runs found. Train model first.")

    run_id = runs[0].info.run_id
    model_uri = f"runs:/{run_id}/model"
    model = mlflow.sklearn.load_model(model_uri)
    return model, run_id

def main():
    spark = (SparkSession.builder
             .appName("StreamingMLInference")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    model, run_id = load_latest_model()
    print(f"Loaded model from MLflow run: {run_id}")

    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", BROKER)
           .option("subscribe", IN_TOPIC)
           .option("startingOffsets", "latest")
           .load())

    parsed = (raw.selectExpr("CAST(value AS STRING) as json_str")
              .select(from_json(col("json_str"), schema).alias("e"))
              .select("e.*")
              .withColumn("event_ts", to_timestamp(col("event_time"))))

    # Windowed features per user
    feats = (parsed
             .withWatermark("event_ts", "2 minutes")
             .groupBy(col("user_id"), window(col("event_ts"), "1 minute"))
             .agg(
                 count("*").alias("tx_count_1m"),
                 avg("amount").alias("avg_amount_1m")
             ))

    # Join features back to events by user and event's window
    enriched = (parsed
                .withColumn("w", window(col("event_ts"), "1 minute"))
                .join(feats, on=[ "user_id", col("w") == col("window") ], how="left")
                .drop("w", "window")
                .fillna({"tx_count_1m": 0, "avg_amount_1m": 0.0}))

    # Score using a UDF-free approach: mapInPandas (keeps it readable and real)
    def score_batch(pdf_iter):
        import pandas as pd
        for pdf in pdf_iter:
            X = pdf[["amount", "is_international", "tx_count_1m"]].copy()
            pdf["score"] = model.predict_proba(X)[:, 1]
            pdf["prediction"] = (pdf["score"] >= 0.5).astype(int)
            yield pdf

    scored = enriched.mapInPandas(
        score_batch,
        schema=enriched.schema.add("score", "double").add("prediction", "int")
    )

    query = (scored.select("event_time", "user_id", "amount", "is_international", "tx_count_1m", "avg_amount_1m", "score", "prediction", "label")
             .writeStream
             .format("console")
             .option("truncate", "false")
             .option("checkpointLocation", "/opt/spark_app/checkpoint")
             .start())

    query.awaitTermination()

if __name__ == "__main__":
    main()
