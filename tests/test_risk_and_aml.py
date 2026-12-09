import pandas as pd
import pytest

from finguard.ml.risk_scoring_udf import compute_transaction_risk_score
from finguard.streaming.aml_stateful_processor import AMLBehavioralStateMachine


class MockValueState:
    """In-memory stand-in for Spark 4.0 RocksDB ValueState."""

    def __init__(self):
        self._value = None

    def exists(self) -> bool:
        return self._value is not None

    def get(self):
        return self._value

    def update(self, new_value) -> None:
        self._value = new_value

    def clear(self) -> None:
        self._value = None


class MockHandle:
    """In-memory stand-in for StatefulProcessorHandle tracking state and timers."""

    def __init__(self):
        self.states = {}
        self.timers = set()

    def getValueState(self, name: str, _schema):
        if name not in self.states:
            self.states[name] = MockValueState()
        return self.states[name]

    def registerTimer(self, expiry_ms: int) -> None:
        self.timers.add(expiry_ms)

    def deleteTimer(self, expiry_ms: int) -> None:
        self.timers.discard(expiry_ms)


class MockExpiredTimerInfo:
    def __init__(self, expiry_ms: int):
        self._expiry_ms = expiry_ms

    def getExpiryTimeInMs(self) -> int:
        return self._expiry_ms


def test_arrow_risk_udf_scoring_bands():
    scores = compute_transaction_risk_score.func(
        amount_usd=pd.Series([45.0, 9200.0, 1500.0]),
        tx_type=pd.Series(["CARD", "WIRE", "WIRE"]),
        merchant_country=pd.Series(["US", "PA", "US"]),
        account_region=pd.Series(["US", "US", "US"]),
        kyc_tier=pd.Series(["LOW", "HIGH", "MEDIUM"]),
        hop_count=pd.Series([0, 3, 1]),
        total_routing_fee_usd=pd.Series([0.0, 180.0, 5.0]),
        is_sanctions_hit=pd.Series([False, False, True]),
    )

    assert len(scores) == 3
    assert scores.iloc[0] < 0.25  # Low-risk domestic card swipe
    assert scores.iloc[1] >= 0.75  # High-risk structuring wire to high-risk jurisdiction
    assert scores.iloc[2] == 1.0  # Confirmed sanctions match overrides to 1.0


def test_stateful_smurfing_and_impossible_travel():
    processor = AMLBehavioralStateMachine()
    handle = MockHandle()
    processor.init(handle)

    batch = pd.DataFrame(
        [
            {
                "transaction_id": "TX-1",
                "event_ts": "2026-06-01T10:00:00Z",
                "account_id": "ACC-TEST-1",
                "customer_token": "tok_abc",
                "tx_type": "WIRE",
                "direction": "CREDIT",
                "merchant_country": "US",
                "amount_usd": 9100.0,
                "ml_risk_score": 0.42,
            },
            {
                "transaction_id": "TX-2",
                "event_ts": "2026-06-01T10:30:00Z",
                "account_id": "ACC-TEST-1",
                "customer_token": "tok_abc",
                "tx_type": "WIRE",
                "direction": "CREDIT",
                "merchant_country": "US",
                "amount_usd": 9400.0,
                "ml_risk_score": 0.43,
            },
            {
                "transaction_id": "TX-3",
                "event_ts": "2026-06-01T11:00:00Z",
                "account_id": "ACC-TEST-1",
                "customer_token": "tok_abc",
                "tx_type": "WIRE",
                "direction": "CREDIT",
                "merchant_country": "US",
                "amount_usd": 9600.0,
                "ml_risk_score": 0.44,
            },
            {
                "transaction_id": "TX-4",
                "event_ts": "2026-06-01T11:10:00Z",
                "account_id": "ACC-TEST-1",
                "customer_token": "tok_abc",
                "tx_type": "CARD",
                "direction": "DEBIT",
                "merchant_country": "US",
                "amount_usd": 50.0,
                "ml_risk_score": 0.05,
            },
            {
                "transaction_id": "TX-5",
                "event_ts": "2026-06-01T11:25:00Z",
                "account_id": "ACC-TEST-1",
                "customer_token": "tok_abc",
                "tx_type": "CARD",
                "direction": "DEBIT",
                "merchant_country": "JP",
                "amount_usd": 120.0,
                "ml_risk_score": 0.18,
            },
        ]
    )

    outputs = list(processor.handleInputRows(("ACC-TEST-1",), iter([batch]), None))
    assert len(outputs) == 1
    alerts_df = outputs[0]

    patterns = set(alerts_df["pattern_type"])
    assert "STATEFUL_SMURFING_SEQUENCE" in patterns
    assert "STATEFUL_IMPOSSIBLE_TRAVEL" in patterns
    assert len(handle.timers) == 1


def test_timer_expiration_evicts_state_and_emits_dormant_burst():
    processor = AMLBehavioralStateMachine()
    handle = MockHandle()
    processor.init(handle)

    # Three mid-risk events that do not individually hit 0.75 but sum to > 1.20
    batch = pd.DataFrame(
        [
            {
                "transaction_id": f"TX-B{i}",
                "event_ts": f"2026-06-01T10:{i * 10:02d}:00Z",
                "account_id": "ACC-BURST",
                "customer_token": "tok_burst",
                "tx_type": "ACH",
                "direction": "DEBIT",
                "merchant_country": "GB",
                "amount_usd": 4500.0,
                "ml_risk_score": 0.45,
            }
            for i in range(3)
        ]
    )

    input_alerts = list(processor.handleInputRows(("ACC-BURST",), iter([batch]), None))
    assert input_alerts == []
    assert handle.states["account_state"].exists()

    expiry_ms = next(iter(handle.timers))
    expired_outputs = list(
        processor.handleExpiredTimer(("ACC-BURST",), None, MockExpiredTimerInfo(expiry_ms))
    )

    assert len(expired_outputs) == 1
    assert expired_outputs[0].iloc[0]["pattern_type"] == "STATEFUL_DORMANT_RISK_BURST"
    assert not handle.states["account_state"].exists()