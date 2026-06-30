from __future__ import annotations

from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from spark.session import get_spark, lake_uri

KAFKA_BOOTSTRAP = "localhost:19092"
TOPIC = "flight-positions"
CHECKPOINT = str(Path(__file__).resolve().parents[2] / "data" / "checkpoints" / "positions")

SCHEMA = StructType(
    [
        StructField("icao24", StringType()),
        StructField("callsign", StringType()),
        StructField("origin_country", StringType()),
        StructField("time_position", LongType()),
        StructField("last_contact", LongType()),
        StructField("longitude", DoubleType()),
        StructField("latitude", DoubleType()),
        StructField("baro_altitude", DoubleType()),
        StructField("on_ground", BooleanType()),
        StructField("velocity", DoubleType()),
        StructField("true_track", DoubleType()),
        StructField("vertical_rate", DoubleType()),
        StructField("geo_altitude", DoubleType()),
        StructField("squawk", StringType()),
        StructField("spi", BooleanType()),
        StructField("position_source", LongType()),
        StructField("server_time", LongType()),
        StructField("ingestion_ts", StringType()),
    ]
)


def main() -> None:
    spark = get_spark("stream-positions")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = (
        raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
        .select("d.*")
        .filter(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
        .withColumn("event_time", F.timestamp_seconds("time_position"))
        .withColumn("position_date", F.to_date("event_time"))
        .withColumn("_processed_at", F.current_timestamp())
    )

    query = (
        parsed.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .partitionBy("position_date")
        .trigger(availableNow=True)
        .start(lake_uri("silver", "positions"))
    )
    query.awaitTermination()

    check = spark.read.format("delta").load(lake_uri("silver", "positions"))
    print(f">>> silver/positions : {check.count():,} lignes")
    check.select(
        "icao24",
        "callsign",
        "origin_country",
        "latitude",
        "longitude",
        "velocity",
        "event_time",
    ).show(8, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
