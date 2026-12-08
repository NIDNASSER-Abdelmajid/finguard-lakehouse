import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("finguard.catalog")
BRONZE_SCHEMA = spark.conf.get("finguard.bronze_schema")
SILVER_SCHEMA = spark.conf.get("finguard.silver_schema")
PII_SCHEMA = spark.conf.get("finguard.pii_schema")
PII_SALT = spark.conf.get("finguard.pii_salt", "finguard_demo_salt_v1")

VALID_CURRENCIES = ["USD", "EUR", "GBP", "MAD", "JPY"]

PAYMENT_EXPECTATIONS = {
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_account_id": "account_id IS NOT NULL",
    "positive_amount": "amount > 0",
    "known_currency": "currency IN ('USD', 'EUR', 'GBP', 'MAD', 'JPY')",
    "valid_event_ts": "event_ts IS NOT NULL",
    "no_rescued_corrupt_data": "_rescued_data IS NULL",
}


# ---------------------------------------------------------------------------
# 1. Isolated PII Tokenization Vault (GDPR Crypto-Shredding Pattern)
# ---------------------------------------------------------------------------
@dlt.view(name="vw_pii_vault_staged")
def vw_pii_vault_staged():
    return (
        dlt.read_stream(f"{BRONZE_SCHEMA}.bronze_customers_cdc")
        .select(
            F.col("customer_id"),
            F.sha2(F.concat_ws(":", F.lit(PII_SALT), F.col("customer_id")), 256).alias("customer_token"),
            F.sha2(F.concat_ws(":", F.lit(PII_SALT), F.col("iban")), 256).alias("iban_token"),
            F.col("full_name"),
            F.col("email"),
            F.col("national_id"),
            F.col("iban"),
            F.col("gdpr_erasure_requested").cast("boolean").alias("gdpr_erasure_requested"),
            F.to_timestamp("event_ts").alias("event_ts"),
            F.lit(None).cast("timestamp").alias("erased_at"),
        )
    )


dlt.create_streaming_table(
    name=f"{PII_SCHEMA}.customer_pii_vault",
    comment="Isolated PII tokenization vault mapping salted tokens to raw customer identifiers",
    table_properties={"quality": "pii_vault"},
)

dlt.apply_changes(
    target=f"{PII_SCHEMA}.customer_pii_vault",
    source="vw_pii_vault_staged",
    keys=["customer_id"],
    sequence_by=F.col("event_ts"),
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------------------
# 2. Payment Validation View (Splits Clean Records vs. Quarantine Audit Trail)
# ---------------------------------------------------------------------------
@dlt.view(name="vw_payments_validated")
def vw_payments_validated():
    raw = dlt.read_stream(f"{BRONZE_SCHEMA}.bronze_payments")

    parsed = raw.withColumn("parsed_event_ts", F.to_timestamp("event_ts")).withColumn(
        "parsed_amount", F.col("amount").cast("double")
    )

    reasons = F.array_compact(
        F.array(
            F.when(F.col("_rescued_data").isNotNull(), F.lit("CORRUPT_OR_RESCUED_JSON")),
            F.when(F.col("transaction_id").isNull(), F.lit("MISSING_TRANSACTION_ID")),
            F.when(F.col("account_id").isNull(), F.lit("MISSING_ACCOUNT_ID")),
            F.when(F.col("parsed_amount").isNull() | (F.col("parsed_amount") <= 0), F.lit("NON_POSITIVE_AMOUNT")),
            F.when(~F.col("currency").isin(VALID_CURRENCIES), F.lit("UNSUPPORTED_CURRENCY")),
            F.when(F.col("parsed_event_ts").isNull(), F.lit("INVALID_TIMESTAMP")),
        )
    )

    return parsed.withColumn("quarantine_reasons", reasons).withColumn(
        "is_valid", F.size(F.col("quarantine_reasons")) == 0
    )


# ---------------------------------------------------------------------------
# 3. Clean Silver Payments (Data Contracts + Watermark Dedup + Higher-Order Arrays)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{SILVER_SCHEMA}.silver_payments",
    comment="Validated, deduplicated payments enriched with multi-hop wire routing metrics",
    table_properties={"quality": "silver"},
)
@dlt.expect_all_or_drop(PAYMENT_EXPECTATIONS)
def silver_payments():
    valid_stream = (
        dlt.read_stream("vw_payments_validated")
        .drop("amount", "event_ts")
        .withColumnRenamed("parsed_amount", "amount")
        .withColumnRenamed("parsed_event_ts", "event_ts")
    )

    deduped = valid_stream.withWatermark("event_ts", "1 hour").dropDuplicates(["transaction_id"])

    return deduped.select(
        F.col("transaction_id"),
        F.col("account_id"),
        F.col("counterparty_name"),
        F.col("tx_type"),
        F.col("direction"),
        F.round(F.col("amount"), 2).alias("amount"),
        F.col("currency"),
        F.col("merchant_country"),
        F.col("event_ts"),
        # Higher-order array operations on nested wire routing_hops
        F.when(F.col("routing_hops").isNotNull(), F.size("routing_hops"))
        .otherwise(F.lit(0))
        .alias("hop_count"),
        F.when(
            F.col("routing_hops").isNotNull(),
            F.round(
                F.aggregate(
                    "routing_hops",
                    F.lit(0.0),
                    lambda acc, h: acc + F.coalesce(h["fee_amount"], F.lit(0.0)),
                ),
                2,
            ),
        )
        .otherwise(F.lit(0.0))
        .alias("total_routing_fee"),
        F.when(
            F.col("routing_hops").isNotNull(),
            F.concat_ws(" -> ", F.transform("routing_hops", lambda h: h["bic"])),
        )
        .otherwise(F.lit(""))
        .alias("routing_bic_path"),
        F.col("_rescued_data"),
        F.col("_ingested_at"),
        F.col("_source_file"),
    )


# ---------------------------------------------------------------------------
# 4. Silver Quarantine Table (100% Auditability for Rejected Records)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{SILVER_SCHEMA}.silver_quarantine_transactions",
    comment="Quarantined payment records that failed Silver data contracts, with failure reasons",
    table_properties={"quality": "silver_quarantine"},
)
def silver_quarantine_transactions():
    return (
        dlt.read_stream("vw_payments_validated")
        .filter(~F.col("is_valid"))
        .select(
            F.col("transaction_id"),
            F.col("account_id"),
            F.col("amount").cast("string").alias("raw_amount"),
            F.col("currency").alias("raw_currency"),
            F.col("event_ts").cast("string").alias("raw_event_ts"),
            F.col("quarantine_reasons"),
            F.col("_rescued_data"),
            F.col("_source_file"),
            F.current_timestamp().alias("_quarantined_at"),
        )
    )