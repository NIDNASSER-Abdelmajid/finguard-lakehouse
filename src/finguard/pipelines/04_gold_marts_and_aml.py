import dlt
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SILVER_SCHEMA = spark.conf.get("finguard.silver_schema")
GOLD_SCHEMA = spark.conf.get("finguard.gold_schema")


# ---------------------------------------------------------------------------
# 1. Gold Dimensions (Current Active Snapshots, Zero Raw PII)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{GOLD_SCHEMA}.gold_dim_customers",
    comment="Current active tokenized customer dimension for BI and compliance",
    table_properties={"quality": "gold"},
)
def gold_dim_customers():
    return (
        dlt.read(f"{SILVER_SCHEMA}.silver_customers_scd2")
        .filter(F.col("__END_AT").isNull())
        .select(
            F.col("customer_token"),
            F.col("iban_token"),
            F.col("country_code"),
            F.col("kyc_tier"),
            F.col("gdpr_erasure_requested"),
            F.col("__START_AT").alias("effective_from"),
        )
    )


@dlt.table(
    name=f"{GOLD_SCHEMA}.gold_dim_accounts",
    comment="Account dimension linked to pseudonymous customer_token",
    table_properties={"quality": "gold"},
)
def gold_dim_accounts():
    accounts = dlt.read(f"{SILVER_SCHEMA}.silver_accounts")
    customers = dlt.read(f"{SILVER_SCHEMA}.silver_customers_scd2").filter(F.col("__END_AT").isNull())

    return (
        accounts.join(customers, on="customer_id", how="left")
        .select(
            accounts["account_id"],
            customers["customer_token"],
            accounts["account_type"],
            accounts["currency"].alias("account_currency"),
            accounts["status"].alias("account_status"),
            accounts["region"],
        )
    )


# ---------------------------------------------------------------------------
# 2. Liquid-Clustered Transaction Fact Table (Multi-Currency + Sanctions)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{GOLD_SCHEMA}.gold_fact_transactions",
    comment="USD-normalized, sanctions-screened transaction fact table with Liquid Clustering",
    cluster_by=["event_date", "account_id"],
    table_properties={"quality": "gold"},
)
def gold_fact_transactions():
    payments = dlt.read(f"{SILVER_SCHEMA}.silver_payments")
    accounts = dlt.read(f"{SILVER_SCHEMA}.silver_accounts")
    customers = dlt.read(f"{SILVER_SCHEMA}.silver_customers_scd2").filter(F.col("__END_AT").isNull())
    fx = dlt.read(f"{SILVER_SCHEMA}.silver_fx_rates")
    sanctions = dlt.read(f"{SILVER_SCHEMA}.silver_sanctions")

    enriched = (
        payments.withColumn("event_date", F.to_date("event_ts"))
        .withColumn("normalized_counterparty", F.upper(F.trim(F.col("counterparty_name"))))
        .join(accounts, on="account_id", how="left")
        .join(customers, on="customer_id", how="left")
        .join(
            fx,
            on=(F.col("event_date") == fx["as_of_date"]) & (payments["currency"] == fx["currency"]),
            how="left",
        )
        .join(
            sanctions,
            on=F.col("normalized_counterparty") == sanctions["normalized_name"],
            how="left",
        )
    )

    rate = F.coalesce(fx["rate_to_usd"], F.lit(1.0))

    return enriched.select(
        payments["transaction_id"],
        F.col("event_date"),
        payments["event_ts"],
        payments["account_id"],
        customers["customer_token"],
        accounts["account_type"],
        accounts["status"].alias("account_status"),
        accounts["region"],
        customers["kyc_tier"],
        payments["tx_type"],
        payments["direction"],
        payments["counterparty_name"],
        payments["merchant_country"],
        payments["currency"].alias("original_currency"),
        payments["amount"].alias("original_amount"),
        rate.alias("fx_rate_to_usd"),
        F.round(payments["amount"] * rate, 2).alias("amount_usd"),
        payments["hop_count"],
        F.round(payments["total_routing_fee"] * rate, 2).alias("total_routing_fee_usd"),
        payments["routing_bic_path"],
        sanctions["entity_id"].isNotNull().alias("is_sanctions_hit"),
        sanctions["sanctions_list"],
    )


# ---------------------------------------------------------------------------
# 3. Deterministic AML Rule Alerts (Sanctions, Smurfing, Impossible Travel)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{GOLD_SCHEMA}.gold_aml_rule_alerts",
    comment="Compliance alert mart capturing sanctions matches, wire structuring, and impossible travel",
    table_properties={"quality": "gold"},
)
def gold_aml_rule_alerts():
    tx = dlt.read(f"{GOLD_SCHEMA}.gold_fact_transactions")

    # Rule A: Wire Structuring / Smurfing (>= 3 credit wires of $8k-$9.99k within 2 hours)
    smurf_candidates = tx.filter(
        (F.col("tx_type") == "WIRE")
        & (F.col("direction") == "CREDIT")
        & (F.col("amount_usd").between(8000.0, 9999.99))
    )
    smurf_win = (
        Window.partitionBy("account_id")
        .orderBy(F.col("event_ts").cast("long"))
        .rangeBetween(-7200, 0)
    )
    smurf_alerts = (
        smurf_candidates.withColumn("wires_in_2h", F.count("*").over(smurf_win))
        .withColumn("cumulative_2h_usd", F.round(F.sum("amount_usd").over(smurf_win), 2))
        .filter(F.col("wires_in_2h") >= 3)
        .select(
            F.col("transaction_id"),
            F.col("event_ts"),
            F.col("account_id"),
            F.col("customer_token"),
            F.lit("STRUCTURING_SMURFING").alias("rule_code"),
            F.lit("HIGH").alias("severity"),
            F.concat(
                F.col("wires_in_2h"),
                F.lit(" sub-$10k wires totaling $"),
                F.col("cumulative_2h_usd"),
                F.lit(" within 2h"),
            ).alias("alert_details"),
        )
    )

    # Rule B: Impossible Card Travel (2 card transactions in different countries within 60 mins)
    card_win = Window.partitionBy("account_id").orderBy(F.col("event_ts").cast("long"))
    travel_alerts = (
        tx.filter(F.col("tx_type") == "CARD")
        .withColumn("prev_country", F.lag("merchant_country").over(card_win))
        .withColumn("prev_ts", F.lag(F.col("event_ts").cast("long")).over(card_win))
        .withColumn("mins_since_prev", F.round((F.col("event_ts").cast("long") - F.col("prev_ts")) / 60.0, 1))
        .filter(
            F.col("prev_country").isNotNull()
            & (F.col("merchant_country") != F.col("prev_country"))
            & (F.col("mins_since_prev") <= 60.0)
        )
        .select(
            F.col("transaction_id"),
            F.col("event_ts"),
            F.col("account_id"),
            F.col("customer_token"),
            F.lit("IMPOSSIBLE_TRAVEL").alias("rule_code"),
            F.lit("CRITICAL").alias("severity"),
            F.concat(
                F.lit("Card used in "),
                F.col("prev_country"),
                F.lit(" then "),
                F.col("merchant_country"),
                F.lit(" within "),
                F.col("mins_since_prev"),
                F.lit(" mins"),
            ).alias("alert_details"),
        )
    )

    # Rule C: Sanctions Watchlist Hit or Frozen Account Activity
    direct_alerts = (
        tx.filter(F.col("is_sanctions_hit") | (F.col("account_status") == "FROZEN"))
        .select(
            F.col("transaction_id"),
            F.col("event_ts"),
            F.col("account_id"),
            F.col("customer_token"),
            F.when(F.col("is_sanctions_hit"), F.lit("SANCTIONS_MATCH"))
            .otherwise(F.lit("FROZEN_ACCOUNT_ACTIVITY"))
            .alias("rule_code"),
            F.lit("CRITICAL").alias("severity"),
            F.when(
                F.col("is_sanctions_hit"),
                F.concat(F.lit("Matched "), F.col("sanctions_list"), F.lit(": "), F.col("counterparty_name")),
            )
            .otherwise(F.lit("Transaction attempted against FROZEN account"))
            .alias("alert_details"),
        )
    )

    return smurf_alerts.unionByName(travel_alerts).unionByName(direct_alerts)


# ---------------------------------------------------------------------------
# 4. Loan Underwriting Summary (Querying Semi-Structured VARIANT Fields)
# ---------------------------------------------------------------------------
@dlt.table(
    name=f"{GOLD_SCHEMA}.gold_loan_underwriting_summary",
    comment="Portfolio underwriting metrics combining typed columns and VARIANT collateral paths",
    table_properties={"quality": "gold"},
)
def gold_loan_underwriting_summary():
    return (
        dlt.read(f"{SILVER_SCHEMA}.silver_loans")
        .groupBy("loan_type")
        .agg(
            F.count("*").alias("application_count"),
            F.round(F.sum("requested_amount_usd"), 2).alias("total_requested_usd"),
            F.round(F.avg("credit_score"), 1).alias("avg_credit_score"),
            F.round(F.avg("debt_to_income"), 3).alias("avg_dti"),
            F.sum(F.when(F.expr("collateral_details:ev_bonus::boolean") == True, 1).otherwise(0)).alias(
                "ev_bonus_count"
            ),
            F.round(F.avg(F.expr("collateral_details:dscr_ratio::double")), 2).alias("avg_sme_dscr"),
        )
    )