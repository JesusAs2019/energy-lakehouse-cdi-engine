import os
import json
import pytest
from datetime import datetime, timezone, timedelta
from activation_engine import EnergyCustomerGoldenRecord, BNAArbitrationEngine

def test_bna_arbitration_rules():
    engine = BNAArbitrationEngine(cooldown_days=30)
    now = datetime(2026, 11, 4, 12, 0, 0, tzinfo=timezone.utc)

    # Case 1: Fully eligible customer
    cust_ok = EnergyCustomerGoldenRecord(
        customer_id="CUST-001",
        mpan_core="1234567890123",
        mprn="98765432",
        email="verified@client.co.uk",
        account_status="ACTIVE",
        marketing_consent=True,
        last_contacted_date=now - timedelta(days=45)
    )
    eligible, reason = engine.evaluate_eligibility(cust_ok, now)
    assert eligible is True
    assert reason == "ELIGIBLE_FOR_ACTIVATION"

    # Case 2: Cooldown violation (contacted 10 days ago)
    cust_cooldown = EnergyCustomerGoldenRecord(
        customer_id="CUST-002",
        mpan_core="1234567890123",
        mprn="98765432",
        email="recent@client.co.uk",
        account_status="ACTIVE",
        marketing_consent=True,
        last_contacted_date=now - timedelta(days=10)
    )
    eligible, reason = engine.evaluate_eligibility(cust_cooldown, now)
    assert eligible is False
    assert "COOLDOWN_ACTIVE" in reason

    # Case 3: Missing Consent
    cust_no_consent = EnergyCustomerGoldenRecord(
        customer_id="CUST-003",
        mpan_core="1234567890123",
        mprn="98765432",
        email="optout@client.co.uk",
        account_status="ACTIVE",
        marketing_consent=False
    )
    eligible, reason = engine.evaluate_eligibility(cust_no_consent, now)
    assert eligible is False
    assert reason == "SUPPRESSED_NO_CONSENT"

def test_manifest_and_checksum_integrity(tmp_path):
    engine = BNAArbitrationEngine()
    data_file = str(tmp_path / "outbound_campaign.csv")
    manifest_file = str(tmp_path / "outbound_campaign.manifest.json")

    records = [
        {"customer_id": "CUST-001", "mpan_core": "1234567890123", "email": "a@domain.com"},
        {"customer_id": "CUST-004", "mpan_core": "9998887776665", "email": "b@domain.com"}
    ]

    manifest = engine.generate_activation_manifest(records, data_file, manifest_file)

    assert os.path.exists(data_file)
    assert os.path.exists(manifest_file)
    assert manifest["record_count"] == 2
    assert len(manifest["sha256_checksum"]) == 64
    