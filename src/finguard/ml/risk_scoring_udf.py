import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType

HIGH_RISK_COUNTRIES = {"KY", "PA", "VG", "AE", "RU", "IR", "KP"}


@pandas_udf(DoubleType())
def compute_transaction_risk_score(
    amount_usd: pd.Series,
    tx_type: pd.Series,
    merchant_country: pd.Series,
    account_region: pd.Series,
    kyc_tier: pd.Series,
    hop_count: pd.Series,
    total_routing_fee_usd: pd.Series,
    is_sanctions_hit: pd.Series,
) -> pd.Series:
    """Vectorized Apache Arrow Pandas UDF scoring transaction AML risk in [0.0, 1.0]."""
    n = len(amount_usd)
    if n == 0:
        return pd.Series(dtype="float64")

    amt = amount_usd.fillna(0.0).to_numpy(dtype="float64")
    hops = hop_count.fillna(0).to_numpy(dtype="float64")
    fees = total_routing_fee_usd.fillna(0.0).to_numpy(dtype="float64")
    sanctions = is_sanctions_hit.fillna(False).to_numpy(dtype="bool")

    # 1. Log-scaled amount pressure (saturates smoothly around $25k+)
    amount_component = np.clip(np.log1p(np.maximum(amt, 0.0)) / np.log1p(25000.0), 0.0, 1.0) * 0.30

    # 2. Structuring / CTR avoidance band ($7,500 - $9,999.99)
    in_structuring_band = (amt >= 7500.0) & (amt < 10000.0)
    structuring_component = np.where(in_structuring_band, 0.25, 0.0)

    # 3. Cross-border & high-risk jurisdiction signal
    country_clean = merchant_country.fillna("US").astype(str).str.upper()
    region_clean = account_region.fillna("US").astype(str).str.upper()
    is_cross_border = (country_clean != region_clean).to_numpy(dtype="bool")
    is_high_risk_geo = country_clean.isin(HIGH_RISK_COUNTRIES).to_numpy(dtype="bool")
    geo_component = np.where(is_high_risk_geo, 0.20, np.where(is_cross_border, 0.08, 0.0))

    # 4. Wire multi-hop complexity & fee-to-principal ratio
    is_wire = (tx_type.fillna("").astype(str).str.upper() == "WIRE").to_numpy(dtype="bool")
    fee_ratio = np.divide(fees, np.maximum(amt, 1.0))
    routing_component = np.where(
        is_wire & ((hops >= 3) | (fee_ratio > 0.015)),
        0.15,
        np.where(hops >= 2, 0.06, 0.0),
    )

    # 5. KYC tier risk multiplier
    kyc_clean = kyc_tier.fillna("MEDIUM").astype(str).str.upper()
    kyc_multiplier = np.select(
        [kyc_clean == "HIGH", kyc_clean == "MEDIUM", kyc_clean == "LOW"],
        [1.20, 1.00, 0.85],
        default=1.00,
    )

    raw_score = (amount_component + structuring_component + geo_component + routing_component) * kyc_multiplier
    final_score = np.where(sanctions, 1.0, np.clip(raw_score, 0.0, 1.0))

    return pd.Series(np.round(final_score, 4))


def enrich_with_risk_scores(df):
    """Applies the Arrow Pandas UDF and assigns a human-readable risk band."""
    scored = df.withColumn(
        "ml_risk_score",
        compute_transaction_risk_score(
            F.col("amount_usd"),
            F.col("tx_type"),
            F.col("merchant_country"),
            F.col("region"),
            F.col("kyc_tier"),
            F.col("hop_count"),
            F.col("total_routing_fee_usd"),
            F.col("is_sanctions_hit"),
        ),
    )
    return scored.withColumn(
        "ml_risk_band",
        F.when(F.col("ml_risk_score") >= 0.75, F.lit("CRITICAL"))
        .when(F.col("ml_risk_score") >= 0.50, F.lit("HIGH"))
        .when(F.col("ml_risk_score") >= 0.25, F.lit("ELEVATED"))
        .otherwise(F.lit("LOW")),
    )