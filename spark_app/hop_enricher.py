"""Spark Structured Streaming hop classifier.

Reads `banking-transactions` from Kafka, broadcast-joins each event against
the seeded account graph, derives hop_n in {1, 2, null}, and writes the
enriched stream to `banking-transactions-enriched`.

hop_n semantics:
  * origin in account graph AND destination in origin's hop1  -> 1
  * origin in account graph AND destination in origin's hop2  -> 2
  * everything else (unknown origin, unrelated destination)   -> null

Designed to be run via spark-submit, e.g.:

    spark-submit \
        --master spark://spark-master:7077 \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        /app/hop_enricher.py
"""

from __future__ import annotations

import logging
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    array_contains,
    broadcast,
    col,
    from_json,
    lit,
    struct,
    to_json,
    when,
)
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("hop-enricher")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
SOURCE_TOPIC = os.getenv("SOURCE_TOPIC", "banking-transactions")
SINK_TOPIC = os.getenv("SINK_TOPIC", "banking-transactions-enriched")
ACCOUNTS_PARQUET = os.getenv("ACCOUNTS_PARQUET", "/data/accounts.parquet")
CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "/checkpoints/hop-enricher")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")
DEBUG_CONSOLE = os.getenv("STREAM_DEBUG_CONSOLE", "0") == "1"

EVENT_SCHEMA = StructType(
    [
        StructField("origin_bank_account_number", StringType(), nullable=True),
        StructField("destination_bank_account_number", StringType(), nullable=True),
        StructField("payment", DoubleType(), nullable=True),
    ]
)


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("hop-enricher")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    log.info("loading accounts from %s", ACCOUNTS_PARQUET)
    # Alias the join key so it does not collide with the source column name
    # after the join (Spark would otherwise emit two `account_number`-style cols).
    accounts = spark.read.parquet(ACCOUNTS_PARQUET).select(
        col("account_number").alias("a_account_number"),
        col("hop1"),
        col("hop2"),
    )
    accounts.printSchema()
    log.info("accounts row count = %d", accounts.count())

    log.info(
        "subscribing to topic=%s broker=%s startingOffsets=%s",
        SOURCE_TOPIC, KAFKA_BOOTSTRAP, STARTING_OFFSETS,
    )
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", SOURCE_TOPIC)
        .option("startingOffsets", STARTING_OFFSETS)
        .load()
    )

    parsed = raw.select(
        from_json(col("value").cast("string"), EVENT_SCHEMA).alias("d")
    ).select("d.*")

    enriched = (
        parsed.join(
            broadcast(accounts),
            parsed["origin_bank_account_number"] == accounts["a_account_number"],
            "left",
        )
        .withColumn(
            "hop_n",
            when(
                array_contains(col("hop1"), col("destination_bank_account_number")),
                lit(1),
            )
            .when(
                array_contains(col("hop2"), col("destination_bank_account_number")),
                lit(2),
            )
            .otherwise(lit(None).cast("integer")),
        )
        .select(
            "origin_bank_account_number",
            "destination_bank_account_number",
            "payment",
            "hop_n",
        )
    )

    kafka_query = (
        enriched.select(
            col("origin_bank_account_number").cast("string").alias("key"),
            to_json(struct(*enriched.columns)).alias("value"),
        )
        .writeStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", SINK_TOPIC)
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .outputMode("append")
        .start()
    )
    log.info(
        "kafka sink started: topic=%s checkpoint=%s",
        SINK_TOPIC, CHECKPOINT_LOCATION,
    )

    queries = [kafka_query]

    if DEBUG_CONSOLE:
        console_query = (
            enriched.writeStream.format("console")
            .option("truncate", "false")
            .option("numRows", 20)
            .outputMode("append")
            .start()
        )
        queries.append(console_query)
        log.info("console debug sink started")

    for q in queries:
        q.awaitTermination()


if __name__ == "__main__":
    main()
