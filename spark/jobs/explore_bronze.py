from __future__ import annotations

from spark.session import get_spark, lake_uri


def main() -> None:
    spark = get_spark("explore-bronze")

    flights = spark.read.format("delta").load(lake_uri("bronze", "flights"))

    print(">>> Schema de bronze/flights")
    flights.printSchema()

    print(f">>> Nombre de lignes : {flights.count():,}")

    print(">>> Aperçu (5 lignes, colonnes clés)")
    flights.select(
        "YEAR",
        "MONTH",
        "DAY",
        "AIRLINE",
        "ORIGIN_AIRPORT",
        "DESTINATION_AIRPORT",
        "DEPARTURE_DELAY",
        "ARRIVAL_DELAY",
    ).show(5, truncate=False)

    print(">>> Nombre de partitions Spark du DataFrame")
    print(flights.rdd.getNumPartitions())

    spark.stop()


if __name__ == "__main__":
    main()
