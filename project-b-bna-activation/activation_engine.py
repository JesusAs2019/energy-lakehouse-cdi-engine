"""
Project B: Energy Customer Golden Record & BNA Activation Dispatcher
Author: ChemData & AI Consulting Ltd
"""

import hashlib
import json
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Tuple, Optional
from pydantic import BaseModel, Field, EmailStr

class EnergyCustomerGoldenRecord(BaseModel):
    customer_id: str
    mpan_core: str = Field(..., pattern=r"^\d{13}$", description="13-digit UK Electricity Meter Point Admin Number")
    mprn: str = Field(..., pattern=r"^\d{6,10}$", description="UK Gas Meter Point Reference Number")
    email: EmailStr
    account_status: str
    marketing_consent: bool
    last_contacted_date: Optional[datetime] = None
    vulnerable_customer_flag: bool = False

class BNAArbitrationEngine:
    def __init__(self, cooldown_days: int = 30):
        self.cooldown_days = cooldown_days

    def evaluate_eligibility(self, record: EnergyCustomerGoldenRecord, evaluation_time: datetime) -> Tuple[bool, str]:
        """
        Enforces business arbitration, contact policy, and suppression rules.
        """
        # Rule 1: Account must be active
        if record.account_status.upper() != "ACTIVE":
            return False, "SUPPRESSED_INACTIVE_ACCOUNT"

        # Rule 2: Explicit marketing consent required (GDPR)
        if not record.marketing_consent:
            return False, "SUPPRESSED_NO_CONSENT"

        # Rule 3: Priority Services Register protection (Vulnerable customers excluded from direct sales pushes)
        if record.vulnerable_customer_flag:
            return False, "SUPPRESSED_VULNERABLE_CUSTOMER_PROTECTION"

        # Rule 4: 30-Day Cooldown Contact Policy
        if record.last_contacted_date:
            cooldown_limit = record.last_contacted_date + timedelta(days=self.cooldown_days)
            if evaluation_time < cooldown_limit:
                days_left = (cooldown_limit - evaluation_time).days
                return False, f"SUPPRESSED_COOLDOWN_ACTIVE_{days_left}_DAYS_REMAINING"

        return True, "ELIGIBLE_FOR_ACTIVATION"

    def generate_activation_manifest(
        self,
        eligible_records: List[Dict],
        output_data_path: str,
        output_manifest_path: str
    ) -> Dict:
        """
        Writes data extract and generates cryptographic SHA-256 manifest for SFTP dispatch.
        """
        # Serialize CSV lines
        lines = ["customer_id,mpan_core,email\n"]
        for r in eligible_records:
            lines.append(f"{r['customer_id']},{r['mpan_core']},{r['email']}\n")
        
        raw_content = "".join(lines).encode("utf-8")
        
        with open(output_data_path, "wb") as f:
            f.write(raw_content)

        # Generate SHA-256 Checksum
        sha256_hash = hashlib.sha256(raw_content).hexdigest()

        manifest = {
            "batch_id": f"BNA-{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}",
            "filename": output_data_path.split("/")[-1],
            "record_count": len(eligible_records),
            "sha256_checksum": sha256_hash,
            "generated_at_utc": datetime.now(timezone.utc).isoformat(),
            "target_system": "SFMC_SFTP_DISPATCH"
        }

        with open(output_manifest_path, "w") as f:
            json.dump(manifest, f, indent=2)

        return manifest
    