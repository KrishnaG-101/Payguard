"""PayGuard Real-Time Event Producer.

Creates Kafka topics (1 partition each for deterministic Flink watermark progression),
seeds customer_profiles once, and streams live payment transactions with realistic
fraud spikes and VIP travel anomalies using Confluent Schema Registry JSON serialization.
"""

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.json_schema import JSONSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
SCHEMAS_DIR = BASE_DIR / "schemas"

CUSTOMERS = [
    {
        "customer_id": "CUST-101",
        "customer_name": "Elena Rostova",
        "tier": "PLATINUM_VIP",
        "home_country": "US",
        "avg_spend": 145.0,
        "lifetime_value": 112000.0,
        "prior_chargebacks": 0,
    },
    {
        "customer_id": "CUST-102",
        "customer_name": "Marcus Vance",
        "tier": "PLATINUM_VIP",
        "home_country": "US",
        "avg_spend": 160.0,
        "lifetime_value": 94500.0,
        "prior_chargebacks": 0,
    },
    {
        "customer_id": "CUST-103",
        "customer_name": "Priya Nair",
        "tier": "GOLD",
        "home_country": "US",
        "avg_spend": 115.0,
        "lifetime_value": 28400.0,
        "prior_chargebacks": 0,
    },
    {
        "customer_id": "CUST-104",
        "customer_name": "Liam O'Connor",
        "tier": "GOLD",
        "home_country": "UK",
        "avg_spend": 105.0,
        "lifetime_value": 19200.0,
        "prior_chargebacks": 1,
    },
    {
        "customer_id": "CUST-105",
        "customer_name": "Devon Brooks",
        "tier": "STANDARD",
        "home_country": "US",
        "avg_spend": 75.0,
        "lifetime_value": 1450.0,
        "prior_chargebacks": 3,
    },
    {
        "customer_id": "CUST-106",
        "customer_name": "Chloe Martin",
        "tier": "STANDARD",
        "home_country": "CA",
        "avg_spend": 82.0,
        "lifetime_value": 980.0,
        "prior_chargebacks": 2,
    },
    {
        "customer_id": "CUST-107",
        "customer_name": "Kenji Sato",
        "tier": "PLATINUM_VIP",
        "home_country": "JP",
        "avg_spend": 150.0,
        "lifetime_value": 87000.0,
        "prior_chargebacks": 0,
    },
    {
        "customer_id": "CUST-108",
        "customer_name": "Sofia Alvarez",
        "tier": "STANDARD",
        "home_country": "US",
        "avg_spend": 68.0,
        "lifetime_value": 2100.0,
        "prior_chargebacks": 2,
    },
]

NORMAL_MERCHANTS = [
    ("Whole Foods Market", "GROCERY", "POS", True),
    ("Starbucks Coffee", "DINING", "IN_APP", True),
    ("Shell Gas Station", "FUEL", "POS", True),
    ("Amazon Marketplace", "RETAIL", "ONLINE", False),
    ("Uber Trip", "TRANSPORT", "IN_APP", False),
    ("Target", "RETAIL", "POS", True),
]


def load_config() -> dict:
    load_dotenv(BASE_DIR / ".env")
    required = [
        "KAFKA_BOOTSTRAP_SERVERS",
        "KAFKA_API_KEY",
        "KAFKA_API_SECRET",
        "SCHEMA_REGISTRY_URL",
        "SCHEMA_REGISTRY_KEY",
        "SCHEMA_REGISTRY_SECRET",
    ]
    missing = [k for k in required if not os.getenv(k)]
    if missing:
        raise RuntimeError(f"Missing required .env variables: {', '.join(missing)}")

    return {
        "kafka": {
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": os.environ["KAFKA_API_KEY"],
            "sasl.password": os.environ["KAFKA_API_SECRET"],
        },
        "sr": {
            "url": os.environ["SCHEMA_REGISTRY_URL"],
            "basic.auth.user.info": (
                f"{os.environ['SCHEMA_REGISTRY_KEY']}:{os.environ['SCHEMA_REGISTRY_SECRET']}"
            ),
        },
    }


def ensure_topics(kafka_conf: dict, topics: list[str]) -> None:
    admin = AdminClient(kafka_conf)
    existing = admin.list_topics(timeout=10).topics
    to_create = [
        NewTopic(name, num_partitions=1, replication_factor=3)
        for name in topics
        if name not in existing
    ]
    if not to_create:
        print(f"Topics already exist: {', '.join(topics)}")
        return

    futures = admin.create_topics(to_create)
    for topic, fut in futures.items():
        try:
            fut.result()
            print(f"Created topic: {topic} (1 partition)")
        except Exception as exc:
            print(f"Topic {topic} notice: {exc}")


def delivery_report(err, msg) -> None:
    if err is not None:
        print(f"[ERROR] Delivery failed for {msg.topic()}: {err}")


def make_normal_tx() -> dict:
    cust = random.choice(CUSTOMERS)
    merchant, category, channel, card_present = random.choice(NORMAL_MERCHANTS)
    amount = round(random.uniform(35.0, 185.0), 2)
    return {
        "tx_id": f"TX-{uuid.uuid4().hex[:8].upper()}",
        "customer_id": cust["customer_id"],
        "merchant": merchant,
        "merchant_category": category,
        "country": cust["home_country"],
        "channel": channel,
        "amount": amount,
        "card_present": card_present,
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


def make_anomaly_tx(scenario: str) -> dict:
    now_iso = datetime.now(timezone.utc).isoformat()
    if scenario == "fraud":
        cust = random.choice([c for c in CUSTOMERS if c["tier"] == "STANDARD"])
        return {
            "tx_id": f"TX-FRD-{uuid.uuid4().hex[:5].upper()}",
            "customer_id": cust["customer_id"],
            "merchant": "ElectroGlobal Offshore Ltd",
            "merchant_category": "HIGH_RISK_ELECTRONICS",
            "country": random.choice(["NG", "RO", "UA"]),
            "channel": "ONLINE",
            "amount": round(random.uniform(2800.0, 4400.0), 2),
            "card_present": False,
            "event_ts": now_iso,
        }
    if scenario == "vip":
        cust = random.choice([c for c in CUSTOMERS if c["tier"] == "PLATINUM_VIP"])
        return {
            "tx_id": f"TX-VIP-{uuid.uuid4().hex[:5].upper()}",
            "customer_id": cust["customer_id"],
            "merchant": "Air France Business & Ritz Paris",
            "merchant_category": "LUXURY_TRAVEL",
            "country": random.choice(["FR", "IT", "CH"]),
            "channel": "POS",
            "amount": round(random.uniform(3600.0, 5200.0), 2),
            "card_present": True,
            "event_ts": now_iso,
        }
    # step-up ambiguous scenario
    cust = random.choice([c for c in CUSTOMERS if c["tier"] == "GOLD"])
    return {
        "tx_id": f"TX-2FA-{uuid.uuid4().hex[:5].upper()}",
        "customer_id": cust["customer_id"],
        "merchant": "Global Digital Gift Exchange",
        "merchant_category": "DIGITAL_GIFT_CARDS",
        "country": "DE",
        "channel": "ONLINE",
        "amount": round(random.uniform(1650.0, 2300.0), 2),
        "card_present": False,
        "event_ts": now_iso,
    }


def seed_profiles(
    producer: Producer,
    key_ser: StringSerializer,
    val_ser: JSONSerializer,
) -> None:
    print("Seeding customer_profiles...")
    for cust in CUSTOMERS:
        producer.produce(
            topic="customer_profiles",
            key=key_ser(cust["customer_id"]),
            value=val_ser(
                cust, SerializationContext("customer_profiles", MessageField.VALUE)
            ),
            on_delivery=delivery_report,
        )
    producer.flush()
    print(f"Seeded {len(CUSTOMERS)} customer profiles into 'customer_profiles'.")


def main() -> None:
    parser = argparse.ArgumentParser(description="PayGuard Kafka Event Simulator")
    parser.add_argument(
        "--skip-seed",
        action="store_true",
        help="Skip seeding customer_profiles (use if already seeded to avoid duplicate join rows)",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=0.45,
        help="Seconds between normal transactions (default: 0.45s)",
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=16,
        help="Initial normal transactions before injecting anomalies (default: 16)",
    )
    args = parser.parse_args()

    cfg = load_config()
    ensure_topics(cfg["kafka"], ["customer_profiles", "transactions"])

    sr_client = SchemaRegistryClient(cfg["sr"])
    profile_schema = (SCHEMAS_DIR / "customer_profile.schema.json").read_text(encoding="utf-8")
    tx_schema = (SCHEMAS_DIR / "transaction.schema.json").read_text(encoding="utf-8")

    key_ser = StringSerializer("utf_8")
    profile_val_ser = JSONSerializer(profile_schema, sr_client)
    tx_val_ser = JSONSerializer(tx_schema, sr_client)

    producer = Producer(cfg["kafka"])

    if not args.skip_seed:
        seed_profiles(producer, key_ser, profile_val_ser)

    print(
        f"Streaming live payments to 'transactions' "
        f"(warmup={args.warmup} normal events, then periodic fraud/VIP/2FA anomalies)..."
    )
    scenarios = ["fraud", "vip", "stepup"]
    count = 0
    scenario_idx = 0

    try:
        while True:
            count += 1
            if count > args.warmup and (count - args.warmup) % 14 == 0:
                scenario = scenarios[scenario_idx % len(scenarios)]
                scenario_idx += 1
                tx = make_anomaly_tx(scenario)
                tag = f"ANOMALY ({scenario.upper()})"
            else:
                tx = make_normal_tx()
                tag = "NORMAL"

            producer.produce(
                topic="transactions",
                key=key_ser(tx["tx_id"]),
                value=tx_val_ser(
                    tx, SerializationContext("transactions", MessageField.VALUE)
                ),
                on_delivery=delivery_report,
            )
            producer.poll(0)
            print(
                f"[{count:04d}] {tag:<18} | {tx['tx_id']} | {tx['customer_id']} | "
                f"${tx['amount']:>8.2f} | {tx['country']} | {tx['merchant']}"
            )
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopping producer cleanly...")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
