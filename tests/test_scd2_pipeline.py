import os
import json
import shutil
import tempfile
import pytest
from src.pipelines.medallion_scd2 import (
    build_spark_session,
    process_bronze_to_silver,
    sync_silver_to_gold_scd2,
)


@pytest.fixture(scope="session")
def spark():
    spark_session = build_spark_session("PytestWindowsDeltaSession")
    yield spark_session
    spark_session.stop()


@pytest.fixture
def temp_delta_dir():
    test_dir = tempfile.mkdtemp(prefix="chemdata_scd2_test_")
    yield test_dir
    if os.path.exists(test_dir):
        shutil.rmtree(test_dir, ignore_errors=True)


def test_scd2_lifecycle(spark, temp_delta_dir):
    silver_dir = os.path.join(temp_delta_dir, "silver")
    gold_dir = os.path.join(temp_delta_dir, "gold")
    raw_batch_1 = os.path.join(temp_delta_dir, "raw_1.json")
    raw_batch_2 = os.path.join(temp_delta_dir, "raw_2.json")

    # 1. Ingest Batch 1 (Initial customer states)
    batch_1_data = [
        {
            "customer_id": "UK-CUST-1001",
            "email": "ALICE@EXAMPLE.COM ",
            "tariff_type": "standard_variable",
            "consent_marketing": "OPT_IN",
            "timestamp": "2026-11-01 08:00:00",
        },
        {
            "customer_id": "UK-CUST-1002",
            "email": "bob@energy.co.uk",
            "tariff_type": "fixed_green_2yr",
            "consent_marketing": "OPT_OUT",
            "timestamp": "2026-11-01 08:00:00",
        },
    ]
    with open(raw_batch_1, "w") as f:
        for row in batch_1_data:
            f.write(json.dumps(row) + "\n")

    process_bronze_to_silver(spark, raw_batch_1, silver_dir)
    sync_silver_to_gold_scd2(spark, silver_dir, gold_dir)

    df_gold_1 = spark.read.format("delta").load(gold_dir)
    assert df_gold_1.count() == 2
    assert df_gold_1.filter("is_current = true").count() == 2

    # 2. Ingest Batch 2 (Customer 1001 updates tariff and email)
    batch_2_data = [
        {
            "customer_id": "UK-CUST-1001",
            "email": "alice.smith@example.com",
            "tariff_type": "agile_h2_flex",
            "consent_marketing": "OPT_IN",
            "timestamp": "2026-11-06 10:00:00",
        }
    ]
    with open(raw_batch_2, "w") as f:
        for row in batch_2_data:
            f.write(json.dumps(row) + "\n")

    process_bronze_to_silver(spark, raw_batch_2, silver_dir)
    sync_silver_to_gold_scd2(spark, silver_dir, gold_dir)

    df_gold_2 = spark.read.format("delta").load(gold_dir)

    # Verify: UK-CUST-1001 must now have 2 rows (1 expired, 1 active)
    records_1001 = df_gold_2.filter("customer_id = 'UK-CUST-1001'").collect()
    assert len(records_1001) == 2

    expired_record = [r for r in records_1001 if not r["is_current"]][0]
    active_record = [r for r in records_1001 if r["is_current"]][0]

    assert expired_record["tariff_type"] == "STANDARD_VARIABLE"
    assert expired_record["valid_to"] is not None

    assert active_record["tariff_type"] == "AGILE_H2_FLEX"
    assert active_record["valid_to"] is None
    assert active_record["email"] == "alice.smith@example.com"
    