#!/usr/bin/env python3

from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import (
    col,
    concat,
    lit,
    when,
    struct,
    array,
    to_json,
)

def main():
    spark = SparkSession.builder.appName("dataproc-kafka-write-app").getOrCreate()

    df = spark.range(200000)

    payload = (
        df.select(
            struct(
                concat(lit("loan_"), col("id")).alias("application_id"),

                struct(
                    concat(lit("cust_"), col("id")).alias("customer_id"),
                    lit("DE-HE").alias("region")
                ).alias("customer"),

                struct(
                    (10000 + (col("id") % 50000)).alias("amount"),
                    lit(36).alias("term_months")
                ).alias("loan"),

                struct(
                    (600 + (col("id") % 250)).alias("score"),
                    when(col("id") % 3 == 0, "low")
                        .when(col("id") % 3 == 1, "medium")
                        .otherwise("high")
                        .alias("risk_level")
                ).alias("scoring"),

                array(
                    struct(
                        lit("passport").alias("type"),
                        lit("verified").alias("status")
                    ),
                    struct(
                        lit("income_statement").alias("type"),
                        lit("verified").alias("status")
                    )
                ).alias("documents"),

                when(col("id") % 2 == 0, "approved")
                    .otherwise("manual_review")
                    .alias("decision_status"),

                lit("2026-05-01T10:15:11Z").alias("submitted_at")
            ).alias("payload")
        )
    )

    kafka_df = payload.select(
        to_json(col("payload")).alias("value")
    )

    kafka_df.write \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "rc1a-4kn51vkdnlh06tu7.mdb.yandexcloud.net:9091") \
        .option("topic", "dataproc-kafka-topic") \
        .option("kafka.security.protocol", "SASL_SSL") \
        .option("kafka.sasl.mechanism", "SCRAM-SHA-512") \
        .option(
            "kafka.sasl.jaas.config",
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            "username=user1 "
            "password=password1;"
        ) \
        .save()

if __name__ == "__main__":
   main()