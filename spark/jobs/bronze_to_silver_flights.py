from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.session import get_spark, lake_uri

INT_COLS = [
    "FLIGHT_NUMBER",
    "DEPARTURE_DELAY",
    "ARRIVAL_DELAY",
    "DISTANCE",
    "AIR_TIME",
    "ELAPSED_TIME",
    "SCHEDULED_TIME",
    "TAXI_OUT",
    "TAXI_IN",
]


def transform(flights: DataFrame, airlines: DataFrame) -> DataFrame:
    typed = flights
    for column in INT_COLS:
        typed = typed.withColumn(column, F.col(column).cast("int"))

    typed = (
        typed.withColumn(
            "flight_date",
            F.make_date(
                F.col("YEAR").cast("int"),
                F.col("MONTH").cast("int"),
                F.col("DAY").cast("int"),
            ),
        )
        .withColumn("month", F.col("MONTH").cast("int"))
        .withColumn("cancelled", F.col("CANCELLED").cast("int") == 1)
        .withColumn("diverted", F.col("DIVERTED").cast("int") == 1)
    )

    airlines_lookup = airlines.select(
        F.col("IATA_CODE").alias("airline_code"),
        F.col("AIRLINE").alias("airline_name"),
    )

    joined = typed.join(
        F.broadcast(airlines_lookup),
        typed["AIRLINE"] == airlines_lookup["airline_code"],
        "left",
    )

    clean = joined.filter(
        F.col("flight_date").isNotNull()
        & F.col("AIRLINE").isNotNull()
        & F.col("ORIGIN_AIRPORT").isNotNull()
    ).dropDuplicates(
        ["flight_date", "AIRLINE", "FLIGHT_NUMBER", "ORIGIN_AIRPORT", "SCHEDULED_DEPARTURE"]
    )

    return clean.select(
        "flight_date",
        "month",
        F.col("AIRLINE").alias("airline_code"),
        "airline_name",
        F.col("FLIGHT_NUMBER").alias("flight_number"),
        F.col("TAIL_NUMBER").alias("tail_number"),
        F.col("ORIGIN_AIRPORT").alias("origin_airport"),
        F.col("DESTINATION_AIRPORT").alias("destination_airport"),
        F.col("SCHEDULED_DEPARTURE").alias("scheduled_departure"),
        F.col("DEPARTURE_DELAY").alias("departure_delay"),
        F.col("ARRIVAL_DELAY").alias("arrival_delay"),
        F.col("DISTANCE").alias("distance"),
        F.col("AIR_TIME").alias("air_time"),
        F.col("ELAPSED_TIME").alias("elapsed_time"),
        "cancelled",
        "diverted",
        F.col("CANCELLATION_REASON").alias("cancellation_reason"),
    ).withColumn("_processed_at", F.current_timestamp())


def main() -> None:
    spark = get_spark("bronze-to-silver-flights")

    flights = spark.read.format("delta").load(lake_uri("bronze", "flights"))
    airlines = spark.read.format("delta").load(lake_uri("bronze", "airlines"))

    silver = transform(flights, airlines)

    (
        silver.write.format("delta")
        .mode("overwrite")
        .partitionBy("month")
        .save(lake_uri("silver", "flights"))
    )

    check = spark.read.format("delta").load(lake_uri("silver", "flights"))
    print(f">>> silver/flights ecrit : {check.count():,} lignes")
    print(">>> Schema Silver (types propres)")
    check.printSchema()
    print(">>> Aperçu")
    check.select(
        "flight_date",
        "airline_code",
        "airline_name",
        "origin_airport",
        "departure_delay",
        "arrival_delay",
        "cancelled",
    ).show(8, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
