from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_date,
    when
)
spark = SparkSession.builder \
    .appName("create-table") \
    .enableHiveSupport() \
    .getOrCreate()


df = spark.read.option("header", "false").csv(
    "s3a://dataengineer-final/2026/06/15/transactions/part-1781476943-c21f969b.00000.csv"
)

df = df.toDF(
    "msno",
    "payment_method_id",
    "payment_plan_days",
    "plan_list_price",
    "actual_amount_paid",
    "is_auto_renew",
    "transaction_date",
    "membership_expire_date",
    "is_cancel"
)

df = (
    df
    .withColumn(
        "transaction_date",
        to_date(col("transaction_date"), "yyyyMMdd")
    )
    .withColumn(
        "membership_expire_date",
        to_date(col("membership_expire_date"), "yyyyMMdd")
    )
    .withColumn(
        "is_auto_renew",
        when(col("is_auto_renew") == "1", True)
        .otherwise(False)
    )
    .withColumn(
        "is_cancel",
        when(col("is_cancel") == "1", True)
        .otherwise(False)
    )
)

df.write.mode("overwrite").option(
    "path","s3a://dataengineer-final/transactionsv2"
).saveAsTable("transactionsv2")