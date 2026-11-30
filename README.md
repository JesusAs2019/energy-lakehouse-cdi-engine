# Enterprise Energy Lakehouse & Customer Golden Layer (CDI) Engine

[![PySpark](https://img.shields.io/badge/PySpark-3.5.1-FDEE21?logo=apachespark&logoColor=black)](https://spark.apache.org/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2.0-00ADD8?logo=delta&logoColor=white)](https://delta.io/)
[![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?logo=pydantic&logoColor=white)](https://docs.pydantic.dev/)
[![Pytest](https://img.shields.io/badge/Tested_with-Pytest-0A9EDC?logo=pytest&logoColor=white)](https://docs.pytest.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

A reference implementation of a production-grade Customer Data Integration (CDI) and Activation Engine designed for the UK energy retail sector. 

The repository provides end-to-end architectures for two core production components:

1. **Project A — Medallion Lakehouse Engine**:
2. 
3.  Delta Lake ACID lakehouse implementing deterministic SHA-256 Change Data Capture (CDC) and Slowly Changing Dimensions (SCD Type 2) historical auditing.
4.  
5. **Project B — BNA Customer Arbitration & Activation Engine**:
6. 
7.  Regulatory arbitration service implementing Priority Services Register (PSR) protections, GDPR marketing consent enforcement, 30-day cross-channel fatigue cooldowns, and cryptographically verified outbound SFTP delivery manifests.

```

## Architecture Overview
```
[ INGESTION & MEDALLION LAKEHOUSE ]
+-------------------------+      +-------------------------+      +-------------------------+
|      Bronze Layer       |      |      Silver Layer       |      |       Gold Layer        |
|  - Raw Ingestion        | ---> |  - Schema Conformity    | ---> |  - SCD Type 2 Audit     |
|  - JSON Events Payload  |      |  - Deterministic Hashes |      |  - Active/Historical    |
|  - Append-Only Storage  |      |  - Deduplication        |      |  - Delta ACID Merges    |
+-------------------------+      +-------------------------+      +-------------------------+
|
v
[ ARBITRATION & ACTIVATION ENGINE ]
+---------------------------------+
|    BNA Policy Evaluation Gate   |
|  - UK MPAN/MPRN Schema Rigor    |
|  - GDPR Opt-In/Opt-Out Checks   |
|  - Vulnerable Customer Guard    |
|  - 30-Day Fatigue Cooldown      |
+---------------------------------+
|
v
[ CRYPTOGRAPHIC SFTP DISPATCH ]
+---------------------------------+
|  - Activated Target Extract     |
|  - SHA-256 Verification Manifest|
|  - Nonce & Batch Serialization  |
+---------------------------------+

```

## Core Capabilities
```
### Project A: Medallion Lakehouse Engine (`src/pipelines/medallion_scd2.py`)

* **Bronze Layer**:
  * Raw payload ingestion with zero data-loss ingestion guarantees.
* **Silver Layer**:
  * Data cleansing, structural casing standardisation, timestamp alignment, and calculation of a deterministic 256-bit hash (`hash_diff`) across monitored business attributes (`email`, `tariff_type`, `consent_marketing`).
* **Gold Layer (SCD Type 2)**:
  * Two-stage atomic Delta Lake `MERGE` operation.
  * Closes previously active records (`is_current = false`, `valid_to = current_timestamp()`) upon identifying hash mutations.
  * Inserts new dimension state records (`is_current = true`, `valid_to = NULL`).
  * Full point-in-time time-travel capability with sub-query transaction isolation.

### Project B: BNA Arbitration & SFTP Manifest Engine (`src/pipelines/bna_activation.py`)

* **Domain Model Validation**: Enforces strict UK utility data structures using Pydantic V2:
  * 13-digit standard Electricity Profile Class/Line Core (`MPAN`).
  * 6-to-10 digit Gas Meter Point Reference Number (`MPRN`).
  * Strict RFC 5322 email syntax validation via `email-validator`.
* **Policy Arbitration Matrix**:
  * **PSR Protection**: Automatic suppression of vulnerable customers from automated marketing pushes.
  * **Consent Filtering**: Enforces explicit opt-in conditions in accordance with UK GDPR.
  * **Fatigue Cooldown**: Evaluates contact timestamps and suppresses outreach within a 30-day window.
* **Cryptographic Handoff**:
  * Compiles eligible activation cohorts into dispatch-ready CSV structures.
  * Generates an accompanying `.manifest.json` containing row counts, UTC batch IDs, and a SHA-256 integrity checksum to prevent in-flight tampering or truncated transfers over SFTP.

```

## Repository Structure
```
energy-lakehouse-cdi-engine/
│
├── src/
│   └── pipelines/
│       ├── init.py
│       ├── medallion_scd2.py         # Medallion Lakehouse & SCD2 Delta logic
│       └── bna_activation.py         # BNA Arbitration & Manifest dispatcher
│
├── tests/
│   ├── init.py
│   ├── test_scd2_pipeline.py         # PySpark & Delta Lake lifecycle test suite
│   └── test_bna_activation.py       # Pydantic validation & suppression rule tests
│
├── requirements.txt                  # Locked production dependencies
├── .gitignore                        # Standard Spark/Delta/Python ignore matrix
└── README.md                         # Architecture and runbook documentation

---

## Engineering Environment & Prerequisites

* **Runtime**: Python 3.10+ (tested on Python 3.12).
* **Java Virtual Machine**: OpenJDK 17.
* **OS Compatibility**: Linux, macOS, and Windows 11 (requires `winutils.exe` and `hadoop.dll` for local Hadoop filesystem interaction).

### Windows Configuration Note
Ensure `HADOOP_HOME` is defined and points to your Hadoop bin folder:
```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:Path;C:\hadoop\bin"
```
Quickstart & Local Test Execution

### 1. Environment Initialization

#### Clone the repository

```

git clone [https://github.com/](https://github.com/)<your-username>/energy-lakehouse-cdi-engine.git
cd energy-lakehouse-cdi-engine
```

#### Create and activate virtual environment
```
python -m venv .venv
```
#### On Linux/macOS:
```
source .venv/bin/activate
```
#### On Windows PowerShell:

```
.\.venv\Scripts\Activate.ps1

```

### 2. Dependency Installation

```
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Run Test Suites

Execute the full test suite covering both Lakehouse Delta operations and BNA arbitration policies

```
python -m pytest -v
```
Expected output:

```
tests/test_scd2_pipeline.py::test_scd2_lifecycle PASSED                     [ 33%]
tests/test_bna_activation.py::test_bna_arbitration_rules PASSED             [ 66%]
tests/test_bna_activation.py::test_manifest_and_checksum_integrity PASSED  [100%]

============================== 3 passed in 4.12s ==============================
```
## Data Model & SCD Type 2 Representation

### Gold Layer Dimension SchemaColumn 

Column Name,Type,Description
customer_id,String,Natural Business Key
email,String,Normalized lowercase email
tariff_type,String,"Standard Variable, Fixed, or Time-of-Use"
consent_marketing,String,OPT_IN / OPT_OUT
hash_diff,String,SHA-256 fingerprint of business attributes
valid_from,Timestamp,Record activation timestamp
valid_to,Timestamp,Expiration timestamp (NULL if current)
is_current,Boolean,Active record flag (true / false)

## Licensing & Attribution

Developed and maintained by ChemData & AI Consulting Ltd. Released under the MIT License.
