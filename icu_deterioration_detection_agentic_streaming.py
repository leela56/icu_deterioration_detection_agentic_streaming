from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, window, last
from pyspark.sql.types import StringType, StructType, StructField, TimestampType
import pandas as pd
import requests

spark = SparkSession.builder \
    .appName("ICUDeteriorationDetection") \
    .getOrCreate()

# Step 1: Ingest vitals stream from Kafka
raw_vitals = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker:9092")
    .option("subscribe", "icu-vitals")
    .load()
)

vitals_df = raw_vitals.selectExpr(
    "CAST(value AS STRING) as payload",
    "timestamp as event_time"
)

# Step 2: Join with latest nursing notes (static Delta table, refreshed hourly)
nursing_notes = spark.read.format("delta").load("/mnt/silver/nursing_notes")

enriched_df = vitals_df.join(
    nursing_notes,
    on="patient_id",
    how="left"
)

# Step 3: Batch LLM calls via mapInPandas
# Row-by-row ai_query() works but kills throughput — batch instead
def assess_deterioration(iterator):
    for pdf in iterator:
        results = []
        
        for _, row in pdf.iterrows():
            prompt = f"""You are a clinical decision support assistant.
Given the following ICU patient data, classify deterioration risk.
Respond ONLY with valid JSON: {{"risk": "HIGH" or "LOW", "confidence": 0.0-1.0, "reason": "one sentence"}}

Vitals (last 30 min): {row['payload']}
Latest nursing note: {row['nursing_note'] or 'No note available'}"""

            response = requests.post(
                "https://your-llm-endpoint/v1/chat",
                json={
                    "model": "llama-3-70b-instruct",
                    "messages": [{"role": "user", "content": prompt}],
                    "max_tokens": 100
                },
                headers={"Authorization": "Bearer YOUR_TOKEN"},
                timeout=2.0  # hard timeout — don't let a slow LLM stall the stream
            )
            
            try:
                assessment = response.json()["choices"][0]["message"]["content"]
            except Exception:
                assessment = '{"risk": "LOW", "confidence": 0.0, "reason": "parse error"}'
            
            results.append(assessment)
        
        pdf["ai_assessment"] = results
        yield pdf

output_schema = StructType([
    StructField("patient_id", StringType()),
    StructField("payload", StringType()),
    StructField("nursing_note", StringType()),
    StructField("event_time", TimestampType()),
    StructField("ai_assessment", StringType())
])

assessed_df = enriched_df.mapInPandas(assess_deterioration, schema=output_schema)

# Step 4: Filter for HIGH risk only
# Confidence threshold avoids auto-alerting on borderline cases
from pyspark.sql.functions import get_json_object

flagged_df = assessed_df \
    .withColumn("risk", get_json_object(col("ai_assessment"), "$.risk")) \
    .withColumn("confidence", get_json_object(col("ai_assessment"), "$.confidence").cast("double")) \
    .filter((col("risk") == "HIGH") & (col("confidence") >= 0.85))

# Step 5: Write with Real-Time Mode — Reverse ETL reads this and pages the nurse
query = (
    flagged_df.writeStream
    .format("delta")
    .option("checkpointLocation", "/mnt/checkpoints/icu_alerts")
    .trigger(processingTime="0 seconds")  # continuous mode, no micro-batch delay
    .start("/mnt/gold/deterioration_alerts")
)
