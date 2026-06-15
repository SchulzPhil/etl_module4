#!/usr/bin/env python3

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    ArrayType
)


def main():
    spark = SparkSession.builder.appName(
        "dataproc-kafka-read-stream-app"
    ).getOrCreate()

    schema = StructType([
        StructField("application_id", StringType()),

        StructField("customer", StructType([
            StructField("customer_id", StringType()),
            StructField("region", StringType())
        ])),

        StructField("loan", StructType([
            StructField("amount", IntegerType()),
            StructField("term_months", IntegerType())
        ])),

        StructField("scoring", StructType([
            StructField("score", IntegerType()),
            StructField("risk_level", StringType())
        ])),

        StructField("documents", ArrayType(
            StructType([
                StructField("type", StringType()),
                StructField("status", StringType())
            ])
        )),

        StructField("decision_status", StringType()),
        StructField("submitted_at", StringType())
    ])

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "rc1a-4kn51vkdnlh06tu7.mdb.yandexcloud.net:9091")
        .option("subscribe", "dataproc-kafka-topic")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "SCRAM-SHA-512")
        .option(
            "kafka.sasl.jaas.config",
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            "username=user1 "
            "password=password1;"
        )
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = raw.select(
        from_json(col("value").cast("string"), schema).alias("data")
    ).select("data.*")

    flat = parsed.select(
        col("application_id"),

        col("customer.customer_id").alias("customer_id"),
        col("customer.region").alias("region"),

        col("loan.amount").alias("loan_amount"),
        col("loan.term_months").alias("loan_term_months"),

        col("scoring.score").alias("score"),
        col("scoring.risk_level").alias("risk_level"),

        col("decision_status"),
        col("submitted_at")
    )

    query = (
        flat.writeStream
        .format("parquet")
        .option("path", "s3a://dataengineer-final/kafka-read-stream-output")
        .outputMode("append")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()