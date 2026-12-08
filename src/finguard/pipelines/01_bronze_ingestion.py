import dlt
from pyspark.sql import functions as F

CATALOG = spark.conf.get("finguard.catalog")
BRONZE_SCHEMA = spark.conf.get("finguard.bronze_schema")
LANDING_PATH = spark.conf.get("finguard.landing_path")


def _ingest_json_stream(subpath: str, table_name: str, comment: str):
    """Reusable Auto Loader factory for immutable Bronze tables."""

    @dlt.table(
        name=f"{BRONZE_SCHEMA}.{table_name}",
        comment=comment,
        table_properties={
            "quality": "bronze",
            "pipelines.autoOptimize.managed": "true",
        },
    )
    def _table():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("rescuedDataColumn", "_rescued_data")
            .load(f"{LANDING_PATH}/{subpath}")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )

    return _table


# 1. Core Banking CDC Feeds (Customers & Accounts)
bronze_customers_cdc = _ingest_json_stream(
    subpath="core_banking_cdc/customers",
    table_name="bronze_customers_cdc",
    comment="Raw immutable customer CDC events (INSERT/UPDATE) from core banking",
)

bronze_accounts_cdc = _ingest_json_stream(
    subpath="core_banking_cdc/accounts",
    table_name="bronze_accounts_cdc",
    comment="Raw immutable account CDC events from core banking",
)

# 2. High-Volume Payments Stream (includes schema drift & corrupt JSON lines)
bronze_payments = _ingest_json_stream(
    subpath="payments",
    table_name="bronze_payments",
    comment="Raw payment gateway events with schema evolution and _rescued_data capture",
)

# 3. Reference Data (Daily FX Rates & Sanctions Watchlist)
bronze_fx_rates = _ingest_json_stream(
    subpath="reference_data/fx_rates",
    table_name="bronze_fx_rates",
    comment="Raw daily currency exchange rates to USD",
)

bronze_sanctions = _ingest_json_stream(
    subpath="reference_data/sanctions",
    table_name="bronze_sanctions",
    comment="Raw OFAC / EU regulatory sanctions watchlist entities",
)


# 4. Semi-Structured Loan Applications using Spark VARIANT + Variant Shredding
@dlt.table(
    name=f"{BRONZE_SCHEMA}.bronze_loans_raw",
    comment="Polymorphic loan applications stored as shredded Spark VARIANT",
    table_properties={
        "quality": "bronze",
        "delta.feature.variantType-preview": "supported",
        "delta.enableVariantShredding": "true",
    },
)
def bronze_loans_raw():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .load(f"{LANDING_PATH}/loan_applications")
        .select(
            F.parse_json(F.col("value")).alias("raw_payload"),
            F.current_timestamp().alias("_ingested_at"),
            F.col("_metadata.file_path").alias("_source_file"),
        )
    )