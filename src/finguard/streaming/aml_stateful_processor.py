from __future__ import annotations

import argparse
import json
from typing import TYPE_CHECKING, Iterator

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming.stateful_processor import (
    StatefulProcessor,
    StatefulProcessorHandle,
)

if TYPE_CHECKING:
    from pyspark.sql.streaming.stateful_processor import (
        ExpiredTimerInfo,
        TimerValues,
    )

from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from finguard.ml.risk_scoring_udf import enrich_with_risk_scores

TWO_HOURS_MS = 2 * 60 * 60 * 1000
ONE_HOUR_MS = 60 * 60 * 1000

STATE_SCHEMA = StructType(
    [
        StructField("recent_events_json", StringType(), True),
        StructField("last_card_country", StringType(), True),
        StructField("last_card_ts_ms", LongType(), True),
        StructField("session_risk_sum", DoubleType(), True),
        StructField("unreported_burst_risk", DoubleType(), True),
        StructField("active_timer_ms", LongType(), True),
    ]
)

ALERT_OUTPUT_SCHEMA = StructType(
    [
        StructField("alert_id", StringType(), False),
        StructField("account_id", StringType(), False),
        StructField("customer_token", StringType(), True),
        StructField("trigger_transaction_id", StringType(), True),
        StructField("alert_ts", TimestampType(), False),
        StructField("pattern_type", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("ml_risk_score", DoubleType(), False),
        StructField("cumulative_window_usd", DoubleType(), False),
        StructField("event_count_in_window", LongType(), False),
        StructField("details", StringType(), False),
    ]
)


class AMLBehavioralStateMachine(StatefulProcessor):
    """Per-account RocksDB state machine tracking multi-event AML velocity and session timers."""

    def init(self, handle: StatefulProcessorHandle) -> None:
        self.handle = handle
        self.account_state = handle.getValueState("account_state", STATE_SCHEMA)

    def handleInputRows(
        self,
        key: tuple,
        rows: Iterator[pd.DataFrame],
        timerValues: TimerValues,
    ) -> Iterator[pd.DataFrame]:
        account_id = str(key[0])
        batches = [df for df in rows if not df.empty]
        if not batches:
            return

        pdf = pd.concat(batches, ignore_index=True)
        pdf["event_ts"] = pd.to_datetime(pdf["event_ts"], utc=True)
        pdf = pdf.sort_values("event_ts").reset_index(drop=True)

        if self.account_state.exists():
            (
                recent_events_json,
                last_card_country,
                last_card_ts_ms,
                session_risk_sum,
                unreported_burst_risk,
                active_timer_ms,
            ) = self.account_state.get()
            recent_events = json.loads(recent_events_json) if recent_events_json else []
        else:
            recent_events = []
            last_card_country = ""
            last_card_ts_ms = 0
            session_risk_sum = 0.0
            unreported_burst_risk = 0.0
            active_timer_ms = 0

        alerts = []
        latest_cust_token = ""

        for _, row in pdf.iterrows():
            ts_ms = int(row["event_ts"].timestamp() * 1000)
            amount_usd = float(row["amount_usd"] or 0.0)
            ml_score = float(row["ml_risk_score"] or 0.0)
            tx_id = str(row["transaction_id"])
            tx_type = str(row["tx_type"] or "")
            direction = str(row["direction"] or "")
            country = str(row["merchant_country"] or "")
            cust_token = str(row["customer_token"] or "")
            latest_cust_token = cust_token

            # Evict events outside the 2-hour sliding behavioral window
            recent_events = [e for e in recent_events if (ts_ms - e["ts_ms"]) <= TWO_HOURS_MS]
            recent_events.append(
                {
                    "tx_id": tx_id,
                    "ts_ms": ts_ms,
                    "amount_usd": amount_usd,
                    "ml_score": ml_score,
                    "tx_type": tx_type,
                    "direction": direction,
                    "cust_token": cust_token,
                }
            )

            session_risk_sum += ml_score
            unreported_burst_risk += ml_score

            window_total_usd = round(sum(e["amount_usd"] for e in recent_events), 2)
            window_count = len(recent_events)
            alert_ts = pd.Timestamp(ts_ms, unit="ms", tz="UTC")

            # Pattern 1: Multi-Wire Structuring Sequence (>= 3 sub-$10k credit wires in 2h)
            smurf_wires = [
                e
                for e in recent_events
                if e["tx_type"] == "WIRE"
                and e["direction"] == "CREDIT"
                and 7500.0 <= e["amount_usd"] < 10000.0
            ]
            if len(smurf_wires) >= 3:
                smurf_sum = round(sum(e["amount_usd"] for e in smurf_wires), 2)
                alerts.append(
                    {
                        "alert_id": f"SMURF-{tx_id}",
                        "account_id": account_id,
                        "customer_token": cust_token,
                        "trigger_transaction_id": tx_id,
                        "alert_ts": alert_ts,
                        "pattern_type": "STATEFUL_SMURFING_SEQUENCE",
                        "severity": "HIGH",
                        "ml_risk_score": ml_score,
                        "cumulative_window_usd": smurf_sum,
                        "event_count_in_window": len(smurf_wires),
                        "details": f"{len(smurf_wires)} sub-$10k credit wires totaling ${smurf_sum} within 2h",
                    }
                )
                unreported_burst_risk = 0.0

            # Pattern 2: Cross-Border Impossible Card Travel (< 60 mins between countries)
            if tx_type == "CARD":
                if (
                    last_card_country
                    and country
                    and country != last_card_country
                    and 0 <= (ts_ms - last_card_ts_ms) <= ONE_HOUR_MS
                ):
                    delta_mins = round((ts_ms - last_card_ts_ms) / 60000.0, 1)
                    alerts.append(
                        {
                            "alert_id": f"TRAVEL-{tx_id}",
                            "account_id": account_id,
                            "customer_token": cust_token,
                            "trigger_transaction_id": tx_id,
                            "alert_ts": alert_ts,
                            "pattern_type": "STATEFUL_IMPOSSIBLE_TRAVEL",
                            "severity": "CRITICAL",
                            "ml_risk_score": ml_score,
                            "cumulative_window_usd": window_total_usd,
                            "event_count_in_window": window_count,
                            "details": f"Card hopped {last_card_country} -> {country} in {delta_mins} mins",
                        }
                    )
                    unreported_burst_risk = 0.0

                last_card_country = country
                last_card_ts_ms = ts_ms

            # Pattern 3: High-Confidence ML Risk Spike
            if ml_score >= 0.75:
                alerts.append(
                    {
                        "alert_id": f"MLRISK-{tx_id}",
                        "account_id": account_id,
                        "customer_token": cust_token,
                        "trigger_transaction_id": tx_id,
                        "alert_ts": alert_ts,
                        "pattern_type": "ML_HIGH_RISK_TRANSACTION",
                        "severity": "CRITICAL",
                        "ml_risk_score": ml_score,
                        "cumulative_window_usd": window_total_usd,
                        "event_count_in_window": window_count,
                        "details": f"Arrow UDF risk score {ml_score:.4f} exceeded 0.75 threshold (${amount_usd:,.2f})",
                    }
                )
                unreported_burst_risk = 0.0

            # Slide the 2-hour event-time inactivity timer forward
            new_timer_ms = ts_ms + TWO_HOURS_MS
            if active_timer_ms and active_timer_ms != new_timer_ms:
                self.handle.deleteTimer(active_timer_ms)
            self.handle.registerTimer(new_timer_ms)
            active_timer_ms = new_timer_ms

        self.account_state.update(
            (
                json.dumps(recent_events),
                last_card_country,
                int(last_card_ts_ms),
                round(float(session_risk_sum), 4),
                round(float(unreported_burst_risk), 4),
                int(active_timer_ms),
            )
        )

        if alerts:
            yield pd.DataFrame(alerts)

    def handleExpiredTimer(
        self,
        key: tuple,
        timerValues: TimerValues,
        expiredTimerInfo: ExpiredTimerInfo,
    ) -> Iterator[pd.DataFrame]:
        account_id = str(key[0])
        expired_ms = int(expiredTimerInfo.getExpiryTimeInMs())

        if not self.account_state.exists():
            return

        (
            recent_events_json,
            _last_card_country,
            _last_card_ts_ms,
            session_risk_sum,
            unreported_burst_risk,
            _active_timer_ms,
        ) = self.account_state.get()

        recent_events = json.loads(recent_events_json) if recent_events_json else []
        last_tx_id = recent_events[-1]["tx_id"] if recent_events else "TIMER_CLOSE"
        cust_token = recent_events[-1].get("cust_token", "") if recent_events else ""
        window_total_usd = round(sum(e["amount_usd"] for e in recent_events), 2)

        # Evict expired session state from RocksDB to bound state size
        self.account_state.clear()

        # Emit a delayed burst alert if cumulative mid-level risk exceeded 1.20 before dormancy
        if unreported_burst_risk >= 1.20:
            yield pd.DataFrame(
                [
                    {
                        "alert_id": f"BURST-{account_id}-{expired_ms}",
                        "account_id": account_id,
                        "customer_token": cust_token,
                        "trigger_transaction_id": last_tx_id,
                        "alert_ts": pd.Timestamp(expired_ms, unit="ms", tz="UTC"),
                        "pattern_type": "STATEFUL_DORMANT_RISK_BURST",
                        "severity": "MEDIUM",
                        "ml_risk_score": round(float(unreported_burst_risk), 4),
                        "cumulative_window_usd": window_total_usd,
                        "event_count_in_window": len(recent_events),
                        "details": (
                            f"2h session expired with cumulative unreported risk "
                            f"{unreported_burst_risk:.2f} across {len(recent_events)} txns"
                        ),
                    }
                ]
            )

    def close(self) -> None:
        pass


def run_stateful_aml_stream(
    catalog: str,
    bronze_schema: str,
    silver_schema: str,
    gold_schema: str,
) -> None:
    """Executes the Arrow UDF + Spark 4.0 transformWithStateInPandas AML stream."""
    spark = SparkSession.builder.getOrCreate()

    target_table = f"{catalog}.{gold_schema}.gold_ml_stateful_aml_alerts"
    checkpoint_path = f"/Volumes/{catalog}/{bronze_schema}/landing/_checkpoints/aml_stateful_processor"

    payments_stream = spark.readStream.table(f"{catalog}.{silver_schema}.silver_payments")
    accounts_df = spark.read.table(f"{catalog}.{silver_schema}.silver_accounts")
    customers_df = spark.read.table(f"{catalog}.{silver_schema}.silver_customers_scd2").filter(
        F.col("__END_AT").isNull()
    )
    fx_df = spark.read.table(f"{catalog}.{silver_schema}.silver_fx_rates")
    sanctions_df = spark.read.table(f"{catalog}.{silver_schema}.silver_sanctions")

    rate = F.coalesce(fx_df["rate_to_usd"], F.lit(1.0))

    tx_stream = (
        payments_stream.withColumn("event_date", F.to_date("event_ts"))
        .withColumn("normalized_counterparty", F.upper(F.trim(F.col("counterparty_name"))))
        .join(accounts_df, on="account_id", how="left")
        .join(customers_df, on="customer_id", how="left")
        .join(
            fx_df,
            on=(F.col("event_date") == fx_df["as_of_date"]) & (payments_stream["currency"] == fx_df["currency"]),
            how="left",
        )
        .join(
            sanctions_df,
            on=F.col("normalized_counterparty") == sanctions_df["normalized_name"],
            how="left",
        )
        .select(
            payments_stream["transaction_id"],
            payments_stream["event_ts"],
            payments_stream["account_id"],
            customers_df["customer_token"],
            accounts_df["region"],
            customers_df["kyc_tier"],
            payments_stream["tx_type"],
            payments_stream["direction"],
            payments_stream["merchant_country"],
            F.round(payments_stream["amount"] * rate, 2).alias("amount_usd"),
            payments_stream["hop_count"],
            F.round(payments_stream["total_routing_fee"] * rate, 2).alias("total_routing_fee_usd"),
            sanctions_df["entity_id"].isNotNull().alias("is_sanctions_hit"),
        )
    )

    scored_stream = enrich_with_risk_scores(tx_stream)

    alerts_stream = (
        scored_stream.withWatermark("event_ts", "1 hour")
        .groupBy("account_id")
        .transformWithStateInPandas(
            statefulProcessor=AMLBehavioralStateMachine(),
            outputStructType=ALERT_OUTPUT_SCHEMA,
            outputMode="Append",
            timeMode="EventTime",
        )
    )

    query = (
        alerts_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()
    print(f"[FinGuard Stateful AML] Alerts materialized to {target_table}")


def main() -> None:
    parser = argparse.ArgumentParser(description="FinGuard Stateful AML Stream Processor")
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--bronze-schema", required=True)
    parser.add_argument("--silver-schema", required=True)
    parser.add_argument("--gold-schema", required=True)
    args = parser.parse_args()

    run_stateful_aml_stream(
        catalog=args.catalog,
        bronze_schema=args.bronze_schema,
        silver_schema=args.silver_schema,
        gold_schema=args.gold_schema,
    )


if __name__ == "__main__":
    main()