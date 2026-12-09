# FinGuard Banking Lakehouse

[![FinGuard Lakehouse CI](https://github.com/NIDNASSER-Abdelmajid/finguard-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/NIDNASSER-Abdelmajid/finguard-lakehouse/actions/workflows/ci.yml)
![Databricks](https://img.shields.io/badge/Databricks-Serverless_%7C_Unity_Catalog-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-4.0_Stateful_Streaming-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-Liquid_Clustering_%7C_VARIANT-00ADD8)
![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)

Production-grade banking data engineering and real-time Anti-Money Laundering (AML) compliance lakehouse built on **Databricks**, **Unity Catalog**, **Databricks Asset Bundles (DABs)**, **Lakeflow Spark Declarative Pipelines**, and **Apache Spark 4.0 Stateful Stream Processing**.

---

## Overview

Modern retail and commercial banking platforms must ingest high-velocity multi-currency payment rails, evolve schemas safely without dropping records, enforce **GDPR Article 17 (Right to Erasure)** without corrupting historical financial ledgers, and detect multi-event fraud patterns in near real time.

**FinGuard Lakehouse** implements these capabilities end-to-end as Infrastructure as Code:
- **Five-Schema Unity Catalog Isolation:** Separates raw ingestion (`bronze`), cleansed domain entities (`silver`), analytical star schemas (`gold`), salted PII mappings (`pii_vault`), and compliance audit logs (`ops`).
- **Declarative Medallion & Data Contracts:** Uses Lakeflow Pipelines with Auto Loader (`_rescued_data`), Spark `VARIANT` shredding, Auto CDC (SCD Type 1 & Type 2), higher-order array transforms, and dead-letter quarantine routing.
- **Two-Stage Real-Time AML Engine:** Combines vectorized **Apache Arrow `@pandas_udf`** behavioral risk scoring with an **Apache Spark 4.0 `transformWithStateInPandas`** RocksDB state machine governed by sliding 2-hour event-time inactivity timers.
- **Automated Governance & Reconciliation:** Enforces dynamic PII masking for erased customers (`vw_authorized_customer_pii`), Delta `OPTIMIZE` maintenance, and end-to-end Bronze-to-Gold completeness invariants.

---

## System Architecture

```mermaid
flowchart LR
    subgraph Landing["Unity Catalog Volume (Landing)"]
        L1["Payments JSON\n(Nested routing_hops)"]
        L2["Customers & Accounts CDC"]
        L3["Loans JSON (Polymorphic)"]
        L4["FX Rates & Sanctions CSV"]
    end

    subgraph Bronze["Bronze Layer (Append-Only)"]
        B1["bronze_payments\n(Auto Loader + _rescued_data)"]
        B2["bronze_customers_cdc\nbronze_accounts_cdc"]
        B3["bronze_loans_raw\n(VARIANT + Shredding)"]
        B4["bronze_fx_rates\nbronze_sanctions"]
    end

    subgraph Governance["Isolated PII Vault"]
        P1["customer_pii_vault\n(Salted SHA-256 Tokens)"]
        P2["vw_authorized_customer_pii\n(GDPR Article 17 Masking)"]
    end

    subgraph Silver["Silver Layer (Cleansed & Tokenized)"]
        S1["silver_payments\n(Expectations + Watermark Dedup + Higher-Order Arrays)"]
        S2["silver_quarantine_transactions\n(Dead-Letter Audit Trail)"]
        S3["silver_customers_scd2 (Auto CDC Type 2)\nsilver_accounts (Auto CDC Type 1)"]
        S4["silver_loans\n(Typed + VARIANT Collateral)"]
    end

    subgraph Gold["Gold Layer & Stateful AML"]
        G1["gold_fact_transactions\n(Liquid Clustered + FX + Sanctions)"]
        G2["gold_dim_customers / gold_dim_accounts\ngold_loan_underwriting_summary"]
        G3["gold_aml_rule_alerts\n(Deterministic SQL Windows)"]
        G4["Arrow @pandas_udf Risk Scorer\n+ Spark 4.0 transformWithStateInPandas\n-> gold_ml_stateful_aml_alerts"]
    end

    subgraph Ops["Ops & Reconciliation"]
        O1["gdpr_erasure_audit\nlakehouse_audit_log"]
    end

    L1 --> B1
    L2 --> B2
    L3 --> B3
    L4 --> B4

    B2 --> P1 --> P2
    B1 --> S1
    B1 --> S2
    B2 --> S3
    B3 --> S4

    S1 --> G1
    S3 --> G2
    B4 --> G1
    S4 --> G2
    G1 --> G3
    S1 --> G4
    S3 --> G4
    P2 -.-> O1
    G1 -.-> O1
    G4 -.-> O1
```

---

## Core Engineering & Governance Patterns

| Capability | Architectural Implementation | Source File |
| :--- | :--- | :--- |
| **Infrastructure as Code** | Multi-schema Unity Catalog topology (`bronze`, `silver`, `gold`, `pii_vault`, `ops`), managed Volumes, Serverless Jobs, and Lakeflow Pipelines defined in DABs | `databricks.yml`, `resources/**/*.yml` |
| **Schema Evolution & Rescued Data** | CloudFiles Auto Loader (`addNewColumns` + `_rescued_data`) capturing malformed JSON payloads without halting ingestion streams | `src/finguard/pipelines/01_bronze_ingestion.py` |
| **Semi-Structured `VARIANT` Shredding** | Native Spark `VARIANT` storage (`parse_json`) with Variant Shredding enabled for polymorphic mortgage, auto, and SME loan collateral | `01_bronze_ingestion.py`, `03_silver_cdc_dimensions.py` |
| **GDPR Crypto-Shredding Readiness** | Raw PII isolated in `pii_vault.customer_pii_vault` mapped to salted SHA-256 `customer_token` and `iban_token`; raw PII is excluded from Silver and Gold | `02_silver_pii_and_quarantine.py`, `maintenance_and_gdpr.py` |
| **Data Contracts & Quarantine** | `@dlt.expect_all_or_drop` paired with a dead-letter `silver_quarantine_transactions` stream tagging explicit `quarantine_reasons` | `src/finguard/pipelines/02_silver_pii_and_quarantine.py` |
| **Higher-Order Array Processing** | Single-pass `F.aggregate` and `F.transform` over nested SWIFT/wire `routing_hops` without row explosion or shuffles | `src/finguard/pipelines/02_silver_pii_and_quarantine.py` |
| **Auto CDC (SCD Type 1 & Type 2)** | Out-of-order CDC streams maintaining historical KYC tier windows (`__START_AT` / `__END_AT`) and current account status | `src/finguard/pipelines/03_silver_cdc_dimensions.py` |
| **Liquid Clustering & Star Schema** | `cluster_by=["event_date", "account_id"]` on multi-currency USD-normalized transaction facts screened against OFAC/EU sanctions | `src/finguard/pipelines/04_gold_marts_and_aml.py` |
| **Vectorized ML Risk Scoring** | Apache Arrow `@pandas_udf` computing continuous `[0.0, 1.0]` behavioral risk scores over columnar NumPy batches | `src/finguard/ml/risk_scoring_udf.py` |
| **Spark 4.0 Stateful AML Engine** | `transformWithStateInPandas` with RocksDB `ValueState` and sliding 2-hour event-time inactivity timers for smurfing, impossible travel, and dormant risk bursts | `src/finguard/streaming/aml_stateful_processor.py` |
| **Operations & Reconciliation** | Automated GDPR Article 17 masking view, Delta `OPTIMIZE`, and Bronze-to-Gold completeness invariants logged to `ops.lakehouse_audit_log` | `src/finguard/ops/maintenance_and_gdpr.py` |

---

## Stateful AML & Risk Scoring Engine

Fraud detection runs across two complementary layers:

1. **Vectorized Feature Scoring (`finguard.ml.risk_scoring_udf`):**
   - Transfers columnar **Apache Arrow** batches directly into NumPy arrays via `@pandas_udf(DoubleType())` to avoid row-by-row Python Pickle serialization overhead.
   - Evaluates log-scaled USD amount pressure (`np.log1p`), Bank Secrecy Act CTR structuring bands (`$7,500–$9,999.99`), cross-border and high-risk jurisdiction flags, multi-hop wire fee-to-principal ratios, KYC tier multipliers, and sanctions overrides.
2. **Per-Account RocksDB State Machine (`finguard.streaming.aml_stateful_processor`):**
   - Uses Apache Spark 4.0's `StatefulProcessor` (`transformWithStateInPandas`) partitioned by `account_id` with event-time watermarks and sliding 2-hour inactivity timers:
     - **`STATEFUL_SMURFING_SEQUENCE`:** Flags 3 or more sub-`$10,000` credit wires arriving within a rolling 2-hour window.
     - **`STATEFUL_IMPOSSIBLE_TRAVEL`:** Flags physical card transactions occurring in different countries within 60 minutes.
     - **`ML_HIGH_RISK_TRANSACTION`:** Flags individual transactions whose Arrow `@pandas_udf` score reaches or exceeds `0.75`.
     - **`STATEFUL_DORMANT_RISK_BURST`:** Fires inside `handleExpiredTimer` when an account goes inactive for 2 hours with cumulative unreported mid-level risk `>= 1.20`, then calls `account_state.clear()` to keep RocksDB state bounded.

---

## Project Structure

```text
finguard-lakehouse/
├── .github/
│   └── workflows/
│       └── ci.yml                                    # Automated pytest, YAML validation, wheel build & DABs check
├── databricks.yml                                    # Root Databricks Asset Bundle configuration
├── pyproject.toml                                    # Hatchling build config, dependencies & CLI entry points
├── uv.lock                                           # Locked Python dependency graph
├── resources/
│   ├── storage.yml                                   # Unity Catalog schemas (bronze, silver, gold, pii_vault, ops) & Volume
│   ├── jobs/
│   │   ├── data_generator_job.yml                    # Serverless core banking feed generator job
│   │   ├── aml_stateful_job.yml                      # Serverless Spark 4.0 stateful AML processor job
│   │   └── ops_maintenance_job.yml                   # Serverless GDPR masking, OPTIMIZE & reconciliation job
│   └── pipelines/
│       └── finguard_lakeflow.yml                     # Lakeflow Spark Declarative Pipeline definition
├── src/
│   └── finguard/
│       ├── generators/
│       │   └── bank_feed.py                          # Synthetic payments, CDC, polymorphic loans & AML anomaly generator
│       ├── pipelines/
│       │   ├── 01_bronze_ingestion.py                # Auto Loader + VARIANT ingestion
│       │   ├── 02_silver_pii_and_quarantine.py        # Salted PII vault, expectations, quarantine & array transforms
│       │   ├── 03_silver_cdc_dimensions.py           # Auto CDC Type 1 & Type 2 + VARIANT loan extraction
│       │   └── 04_gold_marts_and_aml.py              # Liquid-clustered star schema & deterministic AML rules
│       ├── ml/
│       │   └── risk_scoring_udf.py                   # Vectorized Apache Arrow @pandas_udf risk scorer
│       ├── streaming/
│       │   └── aml_stateful_processor.py             # Spark 4.0 transformWithStateInPandas RocksDB state machine
│       └── ops/
│           └── maintenance_and_gdpr.py               # GDPR Article 17 erasure audit, masking view & completeness checks
├── tests/
│   ├── unit/
│   ├── __init__.py
│   └── test_risk_and_aml.py                          # Unit tests for Arrow UDF scoring, state transitions & timer eviction
└── docs/
    ├── adrs/                                         # Architecture Decision Records
    └── images/
        ├── 01_dabs_cli_deploy.png
        ├── 02_uc_storage_and_landing_volume.png
        ├── 03_lakeflow_pipeline_dag_and_expectations.png
        ├── 04_stateful_aml_and_ml_alerts.png
        └── 05_ops_reconciliation_and_gdpr.png
```

---

## Execution Walkthrough & Evidence

### 1. Databricks Asset Bundles (DABs) Validation & Deployment
Infrastructure-as-Code wheel packaging, bundle validation, and deployment of schemas, Volumes, jobs, and pipelines:

![DABs CLI Deployment](docs/images/01_dabs_cli_deploy.png)

### 2. Unity Catalog Storage & Managed Landing Volume
Five isolated schemas (`bronze`, `silver`, `gold`, `pii_vault`, `ops`) and the `landing` Volume populated with multi-currency payments, nested wire routing hops, CDC mutations, polymorphic loan documents, and seeded AML anomalies:

![Unity Catalog Storage and Landing Volume](docs/images/02_uc_storage_and_landing_volume.png)

### 3. Lakeflow Medallion DAG & Data Quality Expectations
End-to-end 15-node declarative pipeline enforcing Silver Data Contracts (`@dlt.expect_all_or_drop`) and routing malformed records to `silver_quarantine_transactions`:

![Lakeflow Pipeline DAG](docs/images/03_lakeflow_pipeline_dag_and_expectations.png)

### 4. Stateful AML & Vectorized Risk Alerts
Apache Arrow `@pandas_udf` scores combined with Spark 4.0 `transformWithStateInPandas` behavioral alerts using pseudonymous `customer_token` identifiers:

![Stateful AML Alerts](docs/images/04_stateful_aml_and_ml_alerts.png)

### 5. Medallion Reconciliation & GDPR Governance Audit
End-to-end Bronze-to-Gold completeness invariants, Delta storage optimization checks, and GDPR Article 17 erasure masking verification logged to `ops.lakehouse_audit_log`:

![Ops Reconciliation and GDPR](docs/images/05_ops_reconciliation_and_gdpr.png)

---

## Quickstart & Deployment

### Prerequisites
- Python **3.11+** with [`uv`](https://docs.astral.sh/uv/) installed
- [Databricks CLI](https://docs.databricks.com/en/dev-tools/cli/install.html) authenticated against your workspace (`databricks configure`)

### 1. Run Local Unit Tests
```bash
uv run --extra dev pytest -v
```

### 2. Build Wheel & Deploy Infrastructure
```bash
uv build --wheel
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

### 3. Execute the End-to-End Lakehouse Workflow
```bash
# 1. Generate core banking landing files (JSON/CSV)
databricks bundle run data_generator_job -t dev

# 2. Run the 15-node Lakeflow Medallion & PII Vault pipeline
databricks pipelines run finguard_lakeflow -t dev

# 3. Execute the Arrow UDF + Spark 4.0 stateful AML stream processor
databricks bundle run aml_stateful_job -t dev

# 4. Run GDPR Article 17 masking, Delta OPTIMIZE & completeness reconciliation
databricks bundle run ops_maintenance_job -t dev
```

---

## Continuous Integration

Every push and pull request to `main` triggers **`.github/workflows/ci.yml`**, which executes:
1. `pytest` unit tests validating the Apache Arrow `@pandas_udf` risk bands, multi-event RocksDB state transitions, and event-time timer eviction.
2. Strict YAML validation across `databricks.yml` and all `resources/**/*.yml` definitions.
3. Wheel packaging via `uv build --wheel` (plus `databricks bundle validate` when workspace secrets are configured).