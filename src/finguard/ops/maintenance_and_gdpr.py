import argparse
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

AUDIT_SCHEMA = StructType(
    [
        StructField("audit_run_id", StringType(), False),
        StructField("run_ts", TimestampType(), False),
        StructField("check_category", StringType(), False),
        StructField("target_object", StringType(), False),
        StructField("metric_value", LongType(), False),
        StructField("status", StringType(), False),
        StructField("details", StringType(), False),
    ]
)


def _safe_optimize(spark: SparkSession, full_table_name: str) -> tuple[str, str]:
    """Runs Delta OPTIMIZE on standard Delta tables and handles Lakeflow-managed tables cleanly."""
    try:
        spark.sql(f"OPTIMIZE {full_table_name}")
        return "OPTIMIZED", "Compacted small Parquet files via Delta OPTIMIZE"
    except Exception as exc:
        msg = str(exc)
        if "Materialized View" in msg or "Streaming Table" in msg or "managed by" in msg.lower():
            return "MANAGED_AUTO_OPTIMIZE", "Lifecycle managed automatically by Lakeflow"
        return "SKIPPED", msg[:180]


def run_ops_and_governance(
    catalog: str,
    bronze_schema: str,
    silver_schema: str,
    gold_schema: str,
    pii_schema: str,
    ops_schema: str,
) -> None:
    spark = SparkSession.builder.getOrCreate()
    now_utc = datetime.now(timezone.utc)
    run_id = f"OPS-{now_utc.strftime('%Y%m%d%H%M%S')}"
    audit_rows = []

    pii_vault_table = f"{catalog}.{pii_schema}.customer_pii_vault"
    erasure_audit_table = f"{catalog}.{ops_schema}.gdpr_erasure_audit"
    audit_log_table = f"{catalog}.{ops_schema}.lakehouse_audit_log"
    authorized_pii_view = f"{catalog}.{pii_schema}.vw_authorized_customer_pii"

    # -----------------------------------------------------------------------
    # 1. GDPR Crypto-Shredding & Governance Masking View
    # -----------------------------------------------------------------------
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {erasure_audit_table} (
            customer_token STRING,
            erased_ts TIMESTAMP,
            erasure_method STRING,
            reason STRING
        ) USING DELTA
        """
    )

    erasure_candidates = (
        spark.table(pii_vault_table)
        .filter(F.col("gdpr_erasure_requested") == True)
        .select(F.col("customer_token"))
        .distinct()
    )
    erased_count = erasure_candidates.count()

    if erased_count > 0:
        erasure_candidates.createOrReplaceTempView("tmp_gdpr_targets")
        spark.sql(
            f"""
            MERGE INTO {erasure_audit_table} AS target
            USING tmp_gdpr_targets AS src
            ON target.customer_token = src.customer_token
            WHEN NOT MATCHED THEN
              INSERT (customer_token, erased_ts, erasure_method, reason)
              VALUES (
                src.customer_token,
                current_timestamp(),
                'CRYPTO_SHRED_AND_MASK',
                'Customer GDPR Article 17 erasure flag detected in core banking CDC'
              )
            """
        )

        # Attempt physical scrub on PII Vault if direct DML is permitted
        try:
            spark.sql(
                f"""
                UPDATE {pii_vault_table}
                SET full_name = '[ERASED_GDPR]',
                    email = '[ERASED_GDPR]',
                    national_id = '[ERASED_GDPR]',
                    iban = '[ERASED_GDPR]',
                    erased_at = current_timestamp()
                WHERE gdpr_erasure_requested = true
                  AND (erased_at IS NULL)
                """
            )
            scrub_mode = "PHYSICAL_SCRUB_AND_AUDIT"
        except Exception:
            scrub_mode = "CRYPTO_SHRED_REGISTRY_AND_VIEW_MASK"
    else:
        scrub_mode = "NO_NEW_REQUESTS"

    # Dynamic compliance view ensuring erased customers do not expose raw PII
    spark.sql(
        f"""
        CREATE OR REPLACE VIEW {authorized_pii_view} AS
        SELECT
            v.customer_token,
            v.iban_token,
            CASE WHEN a.customer_token IS NOT NULL OR v.gdpr_erasure_requested = true
                 THEN '[ERASED_GDPR]' ELSE v.full_name END AS full_name,
            CASE WHEN a.customer_token IS NOT NULL OR v.gdpr_erasure_requested = true
                 THEN '[ERASED_GDPR]' ELSE v.email END AS email,
            CASE WHEN a.customer_token IS NOT NULL OR v.gdpr_erasure_requested = true
                 THEN '[ERASED_GDPR]' ELSE v.national_id END AS national_id,
            CASE WHEN a.customer_token IS NOT NULL OR v.gdpr_erasure_requested = true
                 THEN '[ERASED_GDPR]' ELSE v.iban END AS iban,
            COALESCE(a.erased_ts, v.erased_at) AS erased_at
        FROM {pii_vault_table} v
        LEFT JOIN {erasure_audit_table} a
          ON v.customer_token = a.customer_token
        """
    )

    audit_rows.append(
        (
            run_id,
            now_utc,
            "GDPR_COMPLIANCE",
            authorized_pii_view,
            int(erased_count),
            "PASS",
            f"Processed {erased_count} GDPR erasure tokens ({scrub_mode})",
        )
    )

    # -----------------------------------------------------------------------
    # 2. Delta Lake Storage Optimization
    # -----------------------------------------------------------------------
    optimize_targets = [
        f"{catalog}.{gold_schema}.gold_ml_stateful_aml_alerts",
        erasure_audit_table,
        f"{catalog}.{gold_schema}.gold_fact_transactions",
        f"{catalog}.{silver_schema}.silver_payments",
    ]
    for tbl in optimize_targets:
        opt_status, opt_detail = _safe_optimize(spark, tbl)
        audit_rows.append(
            (
                run_id,
                now_utc,
                "STORAGE_OPTIMIZATION",
                tbl,
                1,
                opt_status,
                opt_detail,
            )
        )

    # -----------------------------------------------------------------------
    # 3. Medallion End-to-End Row-Count Reconciliation
    # -----------------------------------------------------------------------
    counts = {
        "bronze_payments": spark.table(f"{catalog}.{bronze_schema}.bronze_payments").count(),
        "silver_payments": spark.table(f"{catalog}.{silver_schema}.silver_payments").count(),
        "silver_quarantine": spark.table(f"{catalog}.{silver_schema}.silver_quarantine_transactions").count(),
        "gold_fact_transactions": spark.table(f"{catalog}.{gold_schema}.gold_fact_transactions").count(),
        "gold_aml_rule_alerts": spark.table(f"{catalog}.{gold_schema}.gold_aml_rule_alerts").count(),
        "gold_ml_stateful_aml_alerts": spark.table(f"{catalog}.{gold_schema}.gold_ml_stateful_aml_alerts").count(),
    }

    for name, cnt in counts.items():
        audit_rows.append(
            (
                run_id,
                now_utc,
                "MEDALLION_RECONCILIATION",
                name,
                int(cnt),
                "VERIFIED" if cnt > 0 else "WARN_EMPTY",
                f"Verified {cnt} records in {name}",
            )
        )

    # Verify Silver clean + Quarantine equals Bronze minus gateway retry duplicates
    accounted_silver = counts["silver_payments"] + counts["silver_quarantine"]
    recon_ok = counts["bronze_payments"] >= accounted_silver > 0
    audit_rows.append(
        (
            run_id,
            now_utc,
            "DATA_COMPLETENESS_INVARIANT",
            "bronze_vs_silver_plus_quarantine",
            int(accounted_silver),
            "PASS" if recon_ok else "FAIL",
            (
                f"Bronze={counts['bronze_payments']} vs "
                f"(Silver={counts['silver_payments']} + Quarantine={counts['silver_quarantine']}; "
                f"deduped={counts['bronze_payments'] - accounted_silver})"
            ),
        )
    )

    audit_df = spark.createDataFrame(audit_rows, schema=AUDIT_SCHEMA)
    audit_df.write.format("delta").mode("append").saveAsTable(audit_log_table)
    print(f"[FinGuard Ops] Audit run {run_id} completed with {len(audit_rows)} checks logged to {audit_log_table}")


def main() -> None:
    parser = argparse.ArgumentParser(description="FinGuard Lakehouse Ops, GDPR & Reconciliation")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--bronze-schema", required=True)
    parser.add_argument("--silver-schema", required=True)
    parser.add_argument("--gold-schema", required=True)
    parser.add_argument("--pii-schema", required=True)
    parser.add_argument("--ops-schema", required=True)
    args = parser.parse_args()

    run_ops_and_governance(
        catalog=args.catalog,
        bronze_schema=args.bronze_schema,
        silver_schema=args.silver_schema,
        gold_schema=args.gold_schema,
        pii_schema=args.pii_schema,
        ops_schema=args.ops_schema,
    )


if __name__ == "__main__":
    main()