import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

BRONZE_SCHEMA = spark.conf.get("finguard.bronze_schema")
SILVER_SCHEMA = spark.conf.get("finguard.silver_schema")
PII_SALT = spark.conf.get("finguard.pii_salt", "finguard_demo_salt_v1")


# ---------------------------------------------------------------------------
# 1. Tokenized Customer Dimension (SCD Type 2 via Lakeflow Auto CDC)
# ---------------------------------------------------------------------------
@dlt.view(name="vw_customers_cdc_tokenized")
def vw_customers_cdc_tokenized():
    return (
        dlt.read_stream(f"{BRONZE_SCHEMA}.bronze_customers_cdc")
        .select(
            F.col("customer_id"),
            F.sha2(F.concat_ws(":", F.lit(PII_SALT), F.col("customer_id")), 256).alias("customer_token"),
            F.sha2(F.concat_ws(":", F.lit(PII_SALT), F.col("iban")), 256).alias("iban_token"),
            F.col("country_code"),
            F.col("kyc_tier"),
            F.col("gdpr_erasure_requested").cast("boolean").alias("gdpr_erasure_requested"),
            F.to_timestamp("event_ts").alias("event_ts"),
        )
    )


dlt.create_streaming_table(
    name=f"{SILVER_SCHEMA}.silver_customers_scd2",
    comment="PII-free SCD Type 2 customer dimension tracking KYC tier history",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target=f"{SILVER_SCHEMA}.silver_customers_scd2",
    source="vw_customers_cdc_tokenized",
    keys=["customer_id"],
    sequence_by=F.col("event_ts"),
    stored_as_scd_type=2,
    track_history_except_column_list=["event_ts"],
)


# ---------------------------------------------------------------------------
# 2. Account Dimension (SCD Type 1 Current State)
# ---------------------------------------------------------------------------
@dlt.view(name="vw_accounts_cdc_staged")
def vw_accounts_cdc_staged():
    return (
        dlt.read_stream(f"{BRONZE_SCHEMA}.bronze_accounts_cdc")
        .select(
            F.col("account_id"),
            F.col("customer_id"),
            F.col("account_type"),
            F.col("currency"),
            F.col("status"),
            F.col("region"),
            F.to_timestamp("event_ts").alias("event_ts"),
        )
    )


dlt.create_streaming_table(
    name=f"{SILVER_SCHEMA}.silver_accounts",
    comment="Current-state Silver account dimension maintained via Auto CDC",
    table_properties={"quality": "silver"},
)

dlt.apply_changes(
    target=f"{SILVER_SCHEMA}.silver_accounts",
    source="vw_accounts_cdc_staged",
    keys=["account_id"],
    sequence_by=F.col("event_ts"),
    stored_as_scd_type=1,
)


# ---------------------------------------------------------------------------
# 3. Semi-Structured Loan Applications (VARIANT Colon Path Extraction)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{SILVER_SCHEMA}.silver_loans",
    comment="Typed underwriting attributes extracted from shredded VARIANT loan payloads",
    table_properties={
        "quality": "silver",
        "delta.feature.variantType-preview": "supported",
        "delta.enableVariantShredding": "true",
    },
)
@dlt.expect_or_drop("valid_application_id", "application_id IS NOT NULL")
@dlt.expect_or_drop("positive_requested_amount", "requested_amount_usd > 0")
def silver_loans():
    return (
        dlt.read_stream(f"{BRONZE_SCHEMA}.bronze_loans_raw")
        .select(
            F.expr("raw_payload:application_id::string").alias("application_id"),
            F.expr("raw_payload:customer_id::string").alias("customer_id"),
            F.to_timestamp(F.expr("raw_payload:submitted_ts::string")).alias("submitted_ts"),
            F.expr("raw_payload:loan_type::string").alias("loan_type"),
            F.expr("raw_payload:requested_amount_usd::double").alias("requested_amount_usd"),
            F.expr("raw_payload:applicant_metrics.credit_score::int").alias("credit_score"),
            F.expr("raw_payload:applicant_metrics.annual_income_usd::double").alias("annual_income_usd"),
            F.expr("raw_payload:applicant_metrics.debt_to_income::double").alias("debt_to_income"),
            # Keep polymorphic collateral_details (property_city vs. vin vs. dscr_ratio) as VARIANT
            F.expr("raw_payload:collateral_details").alias("collateral_details"),
            F.col("_ingested_at"),
        )
    )


# ---------------------------------------------------------------------------
# 4. Deduplicated Reference Tables (FX Rates & Sanctions Watchlist)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{SILVER_SCHEMA}.silver_fx_rates",
    comment="Latest daily FX conversion rates to USD",
    table_properties={"quality": "silver"},
)
def silver_fx_rates():
    w = Window.partitionBy("as_of_date", "currency").orderBy(F.col("_ingested_at").desc())
    return (
        dlt.read(f"{BRONZE_SCHEMA}.bronze_fx_rates")
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            F.to_date("as_of_date").alias("as_of_date"),
            F.col("currency"),
            F.col("rate_to_usd").cast("double").alias("rate_to_usd"),
        )
    )


@dlt.table(
    name=f"{SILVER_SCHEMA}.silver_sanctions",
    comment="Deduplicated regulatory sanctions watchlist (OFAC / EU)",
    table_properties={"quality": "silver"},
)
def silver_sanctions():
    w = Window.partitionBy("entity_id").orderBy(F.col("_ingested_at").desc())
    return (
        dlt.read(f"{BRONZE_SCHEMA}.bronze_sanctions")
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .select(
            F.col("entity_id"),
            F.col("name").alias("sanctioned_name"),
            F.upper(F.trim(F.col("name"))).alias("normalized_name"),
            F.col("country"),
            F.col("list").alias("sanctions_list"),
        )
    )