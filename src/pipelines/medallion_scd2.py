"""
Medallion Lakehouse Engine with Delta Lake SCD Type 2
Module: energy-lakehouse-cdi-engine
Author: ChemData & AI Consulting Ltd
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable


def build_spark_session(app_name: str = "EnergyLakehouseEngine") -> SparkSession:
    """Builds a local SparkSession configured with Delta Lake catalog extensions."""
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def process_bronze_to_silver(spark: SparkSession, raw_json_path: str, silver_path: str):
    """
    Silver Layer: Schema validation, cleansing, and record hash computation.
    """
    df_raw = spark.read.json(raw_json_path)

    df_clean = (
        df_raw.filter(F.col("customer_id").isNotNull())
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("tariff_type", F.upper(F.trim(F.col("tariff_type"))))
        .dropDuplicates(["customer_id", "timestamp"])
    )

    # Compute deterministic SHA-256 hash for Change Data Capture (CDC)
    df_silver = df_clean.withColumn(
        "hash_diff",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("email"), F.lit("")),
                F.coalesce(F.col("tariff_type"), F.lit("")),
                F.coalesce(F.col("consent_marketing"), F.lit("")),
            ),
            256,
        ),
    )

    df_silver.write.format("delta").mode("overwrite").save(silver_path)
    return df_silver


def sync_silver_to_gold_scd2(spark: SparkSession, silver_path: str, gold_path: str):
    """
    Gold Layer: Implements SCD Type 2 merge pattern.
    Preserves audit history with valid_from, valid_to, and is_current flags.
    """
    df_updates = spark.read.format("delta").load(silver_path)
    now_ts = F.current_timestamp()

    # Initial load if Gold table does not exist
    if not DeltaTable.isDeltaTable(spark, gold_path):
        (
            df_updates.select(
                "customer_id", "email", "tariff_type", "consent_marketing", "hash_diff"
            )
            .withColumn("valid_from", now_ts)
            .withColumn("valid_to", F.lit(None).cast(TimestampType()))
            .withColumn("is_current", F.lit(True))
            .write.format("delta")
            .mode("overwrite")
            .save(gold_path)
        )
        return

    delta_gold = DeltaTable.forPath(spark, gold_path)
    gold_active = delta_gold.toDF().filter(F.col("is_current") == True)

    # Identify records whose monitored attributes changed
    changed_records = (
        df_updates.alias("updates")
        .join(gold_active.alias("gold"), on="customer_id", how="inner")
        .filter(F.col("updates.hash_diff") != F.col("gold.hash_diff"))
        .select("updates.*")
    )

    # Step 1: Expire previous active records (set valid_to, is_current=False)
    delta_gold.alias("target").merge(
        source=changed_records.alias("src"),
        condition="target.customer_id = src.customer_id AND target.is_current = true",
    ).whenMatchedUpdate(
        set={"is_current": F.lit(False), "valid_to": now_ts}
    ).execute()

    # Step 2: Insert new customer records or newly changed active revisions
    new_and_changed = (
        df_updates.alias("u")
        .join(
            delta_gold.toDF().filter(F.col("is_current") == True).alias("g"),
            on=(F.col("u.customer_id") == F.col("g.customer_id"))
            & (F.col("u.hash_diff") == F.col("g.hash_diff")),
            how="left_anti",
        )
        .select(
            "u.customer_id", "u.email", "u.tariff_type", "u.consent_marketing", "u.hash_diff"
        )
        .withColumn("valid_from", now_ts)
        .withColumn("valid_to", F.lit(None).cast(TimestampType()))
        .withColumn("is_current", F.lit(True))
    )

    new_and_changed.write.format("delta").mode("append").save(gold_path)
    