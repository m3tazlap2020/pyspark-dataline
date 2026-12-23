import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType

OUTPUT_MODE = "update"

# Get the directory where flights-egypt.py is located
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Point to Spark_Data_Pipline/logs regardless of where spark-submit is run from
LOG_DIR = os.path.abspath(os.path.join(BASE_DIR, "..", "logs"))
LOG_FILE = os.path.join(LOG_DIR, "ingest_counts.log")

CHECKPOINT_BASE = BASE_DIR

os.makedirs(LOG_DIR, exist_ok=True)

spark = (
    SparkSession.builder
    .config("spark.ui.enabled", "false")
    .appName("FlightsOverNileDelta")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw_schema = StructType([
    StructField("icao24",         StringType(), True),
    StructField("origin_country", StringType(), True),
    StructField("baro_altitude",  StringType(), True),
    StructField("on_ground",      StringType(), True),
    StructField("velocity",       StringType(), True),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "flights-egypt")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

records = (
    raw.select(
        from_json(col("value").cast("string"), raw_schema).alias("r"),
        col("timestamp").alias("event_time"),
    )
    .select(
        col("r.icao24").alias("icao24"),
        col("r.origin_country").alias("origin_country"),
        col("r.baro_altitude").cast("double").alias("baro_altitude"),
        col("r.on_ground").cast("boolean").alias("on_ground"),
        col("r.velocity").cast("double").alias("velocity"),
        col("event_time"),
    )
    .where(col("icao24").isNotNull())
    .withWatermark("event_time", "5 minutes")
)

agg = (
    records
    .groupBy(F.window("event_time", "5 minutes"), "origin_country")
    .agg(
        F.size(F.collect_set("icao24")).alias("aircraft"),
        F.avg("baro_altitude").alias("avg_alt_m"),
        F.avg("velocity").alias("avg_vel_ms"),
    )
)

pretty = agg.select(
    col("window.start").alias("win_start"),
    col("window.end").alias("win_end"),
    "origin_country",
    "aircraft",
    F.round("avg_alt_m", 0).alias("avg_alt_m"),
    F.round(col("avg_vel_ms") * 3.6, 1).alias("avg_kmh"),
)


def print_ingest_log():
    if not os.path.exists(LOG_FILE) or os.path.getsize(LOG_FILE) == 0:
        return
    logs_df = (
        spark.read.text(LOG_FILE)
        .withColumn("seq", F.regexp_extract(col("value"), r"^json\s+(\d+)\s*:", 1).cast("int"))
        .withColumn("json_id", F.regexp_extract(col("value"), r"^(json\s+\d+)\s*:", 1))
        .withColumn("dropped", F.regexp_extract(col("value"), r":\s*(\d+)\s*,", 1).cast("int"))
        .withColumn("kept", F.regexp_extract(col("value"), r",\s*(\d+)\s*$", 1).cast("int"))
        .where(col("json_id") != "")
        .orderBy("seq")
        .select("json_id", "dropped", "kept")
    )
    print("=== Ingest Log (Per JSON File) ===")
    logs_df.show(n=1000, truncate=False)
    print("=== Ingest Totals (All JSON Files) ===")
    logs_df.agg(
        F.coalesce(F.sum("dropped"), F.lit(0)).alias("total_dropped"),
        F.coalesce(F.sum("kept"), F.lit(0)).alias("total_kept"),
    ).show(truncate=False)


last_log_mtime = 0


def process_batch(batch_df, batch_id):
    global last_log_mtime

    if not batch_df.isEmpty():
        print(f"=== Aircraft Stats (Batch {batch_id}) ===")
        batch_df.show(truncate=False)

    if os.path.exists(LOG_FILE):
        current_mtime = os.path.getmtime(LOG_FILE)
        if current_mtime != last_log_mtime:
            last_log_mtime = current_mtime
            print_ingest_log()


flights_query = (
    pretty.writeStream
    .queryName("flights_agg")
    .outputMode(OUTPUT_MODE)
    .option("checkpointLocation", f"{CHECKPOINT_BASE}/checkpoint_flights")
    .trigger(processingTime="10 seconds")
    .foreachBatch(process_batch)
    .start()
)

try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\nStopping stream gracefully...")
finally:
    flights_query.stop()
    spark.stop()
