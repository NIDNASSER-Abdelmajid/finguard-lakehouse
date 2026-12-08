import argparse
import json
import random 
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path 

CURRENCIES = ["MAD", "EUR", "GBP", "JPY", "USD"]
COUNTRIES = ["MA", "FR", "GB", "DE", "JP", "US"]
HOT_ACCOUNTS = ["ACC_CLEARING_EU_001", "ACC_CLEARING_US_001"]
SANCTIONED_ENTITIES = [
    {"entity_id": "OFAC-9001", "name": "Boreal Shadow Holdings LLC", "country": "XX", "list": "OFAC"},
    {"entity_id": "EU-4412", "name": "Caspian Shell Trading SA", "country": "YY", "list": "EU_SANCTIONS"},
]

def _write_jsonl(path: Path, records: list[dict | str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(rec if isinstance(rec, str) else json.dumps(rec))
            fh.write("\n")


def generate_cdc(rng: random.Random, batch_ts: datetime, num_customers: int) -> tuple[list[dict], list[dict]]:
    customers, accounts = [], []
    for i in range(1, num_customers + 1):
        cust_id = f"CUST_{i:05d}"
        acct_id = f"ACC_{i:05d}"
        country = rng.choice(COUNTRIES)
        kyc_tier = rng.choices(["LOW", "MEDIUM", "HIGH"], weights=[0.7, 0.2, 0.1])[0]

        # Initial INSERT + occasional UPDATE (KYC upgrade / GDPR erasure request)
        customers.append({
            "op": "INSERT",
            "event_ts": (batch_ts - timedelta(minutes=30)).isoformat(),
            "customer_id": cust_id,
            "full_name": f"Client {i:05d} Benali",
            "email": f"client.{i:05d}@finguard-demo.test",
            "national_id": f"NID-{country}-{100000 + i}",
            "iban": f"{country}76{30000 + i:010d}{90000 + i:010d}",
            "country_code": country,
            "kyc_tier": kyc_tier,
            "gdpr_erasure_requested": False,
        })
        if i % 15 == 0:
            customers.append({
                "op": "UPDATE",
                "event_ts": batch_ts.isoformat(),
                "customer_id": cust_id,
                "full_name": f"Client {i:05d} Benali",
                "email": f"client.{i:05d}@finguard-demo.test",
                "national_id": f"NID-{country}-{100000 + i}",
                "iban": f"{country}76{30000 + i:010d}{90000 + i:010d}",
                "country_code": country,
                "kyc_tier": "HIGH",
                "gdpr_erasure_requested": (i % 45 == 0),
            })

        accounts.append({
            "op": "INSERT",
            "event_ts": (batch_ts - timedelta(minutes=25)).isoformat(),
            "account_id": acct_id,
            "customer_id": cust_id,
            "account_type": rng.choice(["CHECKING", "SAVINGS", "BUSINESS"]),
            "currency": rng.choice(CURRENCIES),
            "status": "FROZEN" if i % 40 == 0 else "ACTIVE",
            "region": "EMEA" if country in {"MA", "FR", "GB", "DE"} else "GLOBAL",
        })

    # Seed clearinghouse hot-key accounts so skewed joins match real dimensions
    for hot_acct in HOT_ACCOUNTS:
        accounts.append({
            "op": "INSERT",
            "event_ts": (batch_ts - timedelta(minutes=30)).isoformat(),
            "account_id": hot_acct,
            "customer_id": "CUST_00001",
            "account_type": "CLEARINGHOUSE",
            "currency": "EUR" if "EU" in hot_acct else "USD",
            "status": "ACTIVE",
            "region": "EMEA" if "EU" in hot_acct else "GLOBAL",
        })
    return customers, accounts


def generate_payments(rng: random.Random, batch_ts: datetime, num_tx: int, num_customers: int) -> list[dict | str]:
    records: list[dict | str] = []
    for idx in range(num_tx):
        tx_id = f"TX-{batch_ts.strftime('%Y%m%d%H%M')}-{idx:06d}"
        # Inject ~25% hot-key skew on clearinghouse accounts
        if rng.random() < 0.25:
            acct_id = rng.choice(HOT_ACCOUNTS)
        else:
            acct_id = f"ACC_{rng.randint(1, num_customers):05d}"

        tx_type = rng.choice(["CARD", "WIRE", "ATM"])
        ts = batch_ts - timedelta(seconds=rng.randint(0, 3600))
        payload = {
            "transaction_id": tx_id,
            "account_id": acct_id,
            "counterparty_name": (
                SANCTIONED_ENTITIES[0]["name"] if idx % 120 == 0 else f"Merchant_{rng.randint(1, 500)}"
            ),
            "tx_type": tx_type,
            "direction": rng.choice(["DEBIT", "CREDIT"]),
            "amount": round(rng.uniform(5.0, 2500.0), 2),
            "currency": rng.choice(CURRENCIES),
            "merchant_country": rng.choice(COUNTRIES),
            "event_ts": ts.isoformat(),
            # Multi-leg routing hops array for Spark higher-order functions
            "routing_hops": [
                {"bic": "FINGMAMC", "fee_amount": round(rng.uniform(0.5, 4.0), 2), "hop_order": 1},
                {"bic": "CHASUS33", "fee_amount": round(rng.uniform(1.0, 8.0), 2), "hop_order": 2},
            ] if tx_type == "WIRE" else [],
        }

        # Schema drift injection (tests Auto Loader _rescued_data)
        if idx % 50 == 0:
            payload["crypto_merchant_flag"] = True

        # Dirty records injection (tests Silver Data Contracts & Quarantine)
        if idx % 75 == 0:
            payload["amount"] = -150.00
        elif idx % 85 == 0:
            payload["currency"] = "INVALID_CCY"

        records.append(payload)

        # Payment gateway duplicate retry (tests stateful deduplication)
        if idx % 60 == 0:
            records.append(payload.copy())

    # Deterministic AML Pattern 1: Smurfing (4 wires ~$8.7k-$9.4k within 2 hours)
    for leg in range(4):
        records.append({
            "transaction_id": f"TX-SMURF-{batch_ts.strftime('%H%M')}-{leg}",
            "account_id": "ACC_00007",
            "counterparty_name": "Cash Deposit Branch",
            "tx_type": "WIRE",
            "direction": "CREDIT",
            "amount": round(8750.0 + leg * 210.0, 2),
            "currency": "USD",
            "merchant_country": "US",
            "event_ts": (batch_ts - timedelta(minutes=20 * leg)).isoformat(),
            "routing_hops": [{"bic": "BOFAUS3N", "fee_amount": 5.0, "hop_order": 1}],
        })

    # Deterministic AML Pattern 2: Impossible Travel (MA -> JP in 20 minutes)
    records.append({
        "transaction_id": f"TX-TRAVEL-A-{batch_ts.strftime('%H%M')}",
        "account_id": "ACC_00013",
        "counterparty_name": "Casablanca Airport DutyFree",
        "tx_type": "CARD",
        "direction": "DEBIT",
        "amount": 320.00,
        "currency": "MAD",
        "merchant_country": "MA",
        "event_ts": (batch_ts - timedelta(minutes=25)).isoformat(),
        "routing_hops": [],
    })
    records.append({
        "transaction_id": f"TX-TRAVEL-B-{batch_ts.strftime('%H%M')}",
        "account_id": "ACC_00013",
        "counterparty_name": "Tokyo Ginza Electronics",
        "tx_type": "CARD",
        "direction": "DEBIT",
        "amount": 4850.00,
        "currency": "JPY",
        "merchant_country": "JP",
        "event_ts": (batch_ts - timedelta(minutes=5)).isoformat(),
        "routing_hops": [],
    })

    # Malformed JSON line (tests Auto Loader corrupt-record rescue)
    records.append('{"transaction_id": "TX-CORRUPT-01", "amount": "BROKEN_JSON')
    return records


def generate_loans(rng: random.Random, batch_ts: datetime, num_loans: int, num_customers: int) -> list[dict]:
    """Variable-schema nested JSON designed for Spark VARIANT + Variant Shredding."""
    loans = []
    for _ in range(num_loans):
        loan_type = rng.choice(["MORTGAGE", "AUTO", "SME_BRIDGE"])
        collateral: dict
        if loan_type == "MORTGAGE":
            collateral = {"property_city": rng.choice(["Rabat", "Paris", "London"]), "appraisal_usd": rng.randint(150000, 900000)}
        elif loan_type == "AUTO":
            collateral = {"vin": f"VIN{rng.randint(100000, 999999)}", "year": rng.randint(2020, 2026), "ev_bonus": rng.choice([True, False])}
        else:
            collateral = {"invoices_pledged": rng.randint(5, 40), "dscr_ratio": round(rng.uniform(1.1, 2.8), 2)}

        loans.append({
            "application_id": f"LOAN-{uuid.uuid4().hex[:10].upper()}",
            "customer_id": f"CUST_{rng.randint(1, num_customers):05d}",
            "submitted_ts": batch_ts.isoformat(),
            "loan_type": loan_type,
            "requested_amount_usd": round(rng.uniform(10000, 500000), 2),
            "applicant_metrics": {
                "credit_score": rng.randint(540, 840),
                "annual_income_usd": rng.randint(35000, 260000),
                "debt_to_income": round(rng.uniform(0.12, 0.58), 2),
            },
            "collateral_details": collateral,
        })
    return loans


def generate_reference(batch_ts: datetime) -> tuple[list[dict], list[dict]]:
    as_of = batch_ts.date().isoformat()
    fx_rates = [
        {"as_of_date": as_of, "currency": "USD", "rate_to_usd": 1.0000},
        {"as_of_date": as_of, "currency": "EUR", "rate_to_usd": 1.0850},
        {"as_of_date": as_of, "currency": "GBP", "rate_to_usd": 1.2700},
        {"as_of_date": as_of, "currency": "MAD", "rate_to_usd": 0.1010},
        {"as_of_date": as_of, "currency": "JPY", "rate_to_usd": 0.0067},
    ]
    return fx_rates, SANCTIONED_ENTITIES


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic FinGuard banking feeds.")
    parser.add_argument("--landing-path", required=True, help="Target Unity Catalog Volume root path")
    parser.add_argument("--num-customers", type=int, default=200)
    parser.add_argument("--num-transactions", type=int, default=2000)
    parser.add_argument("--num-loans", type=int, default=100)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    batch_ts = datetime.now(timezone.utc)
    batch_id = batch_ts.strftime("%Y%m%d_%H%M%S")
    root = Path(args.landing_path)

    customers, accounts = generate_cdc(rng, batch_ts, args.num_customers)
    payments = generate_payments(rng, batch_ts, args.num_transactions, args.num_customers)
    loans = generate_loans(rng, batch_ts, args.num_loans, args.num_customers)
    fx_rates, sanctions = generate_reference(batch_ts)

    _write_jsonl(root / "core_banking_cdc" / "customers" / f"customers_{batch_id}.json", customers)
    _write_jsonl(root / "core_banking_cdc" / "accounts" / f"accounts_{batch_id}.json", accounts)
    _write_jsonl(root / "payments" / f"payments_{batch_id}.json", payments)
    _write_jsonl(root / "loan_applications" / f"loans_{batch_id}.json", loans)
    _write_jsonl(root / "reference_data" / "fx_rates" / f"fx_{batch_id}.json", fx_rates)
    _write_jsonl(root / "reference_data" / "sanctions" / f"sanctions_{batch_id}.json", sanctions)

    print(f"[FinGuard Generator] Batch {batch_id} written to {root}")
    print(f"  customers_cdc={len(customers)}, accounts_cdc={len(accounts)}, payments={len(payments)}, loans={len(loans)}")


if __name__ == "__main__":
    main()