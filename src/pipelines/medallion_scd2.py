"""
Medallion Lakehouse Engine with Delta Lake SCD Type 2
Module: energy-lakehouse-cdi-engine
Author: ChemData & AI Consulting Ltd
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, TimestampType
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
    Silver Layer: Schema validation, cleansing, deduplication, and deterministic CDC hash calculation.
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
    Gold Layer: Implements production single-pass atomic SCD Type 2 MERGE pattern.
    Preserves audit history with valid_from, valid_to, and is_current flags.
    """
    df_updates = spark.read.format("delta").load(silver_path)
    now_ts = F.current_timestamp()

    # Initial load: initialize Gold table if it does not exist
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

    # 1. Fetch currently active Gold records
    df_gold_active = (
        delta_gold.toDF()
        .filter(F.col("is_current") == True)
        .select(
            F.col("customer_id").alias("gold_customer_id"),
            F.col("hash_diff").alias("gold_hash_diff"),
        )
    )

    # 2. Filter incoming Silver updates: only process net-new IDs or modified records
    df_candidates = (
        df_updates.alias("src")
        .join(
            df_gold_active.alias("tgt"),
            on=F.col("src.customer_id") == F.col("tgt.gold_customer_id"),
            how="left",
        )
        .filter(
            F.col("tgt.gold_customer_id").isNull()
            | (F.col("src.hash_diff") != F.col("tgt.gold_hash_diff"))
        )
        .select("src.*")
    )

    # 3. Construct staging union:
    # A) Keyed rows (merge_key = customer_id) to match and expire outdated active records
    df_staged_updates = df_candidates.withColumn("merge_key", F.col("customer_id"))

    # B) Unkeyed rows (merge_key = NULL) to bypass match and force insert of new active revisions
    df_staged_inserts = df_candidates.withColumn("merge_key", F.lit(None).cast(StringType()))

    df_staged_union = df_staged_updates.unionByName(df_staged_inserts)

    # 4. Atomic single-pass Delta Lake MERGE
    (
        delta_gold.alias("target")
        .merge(
            source=df_staged_union.alias("source"),
            condition=(
                (F.col("target.customer_id") == F.col("source.merge_key"))
                & (F.col("target.is_current") == True)
                & (F.col("target.hash_diff") != F.col("source.hash_diff"))
            ),
        )
        .whenMatchedUpdate(
            set={
                "is_current": F.lit(False),
                "valid_to": now_ts,
            }
        )
        .whenNotMatchedInsert(
            condition=F.col("source.merge_key").isNull(),
            values={
                "customer_id": F.col("source.customer_id"),
                "email": F.col("source.email"),
                "tariff_type": F.col("source.tariff_type"),
                "consent_marketing": F.col("source.consent_marketing"),
                "hash_diff": F.col("source.hash_diff"),
                "valid_from": now_ts,
                "valid_to": F.lit(None).cast(TimestampType()),
                "is_current": F.lit(True),
            },
        )
        .execute()
    )
    