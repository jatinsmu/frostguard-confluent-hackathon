#!/usr/bin/env python3
"""
FrostGuard: Autonomous Fraud Detection & FINTRAC Compliance for Canadian Banking
Transaction Data Generator

Generates 24 hours of synthetic Canadian financial transactions with embedded
card-testing fraud patterns and publishes to Confluent Cloud Kafka.

The fraud spike simulates a compromised merchant terminal at a Toronto electronics
retailer, with stolen card numbers being tested in rapid succession using
micro-transactions ($0.50-$2.00) — a classic card testing attack pattern that
Canadian banks must report to FINTRAC under the Proceeds of Crime (Money
Laundering) and Terrorist Financing Act.

Usage:
    uv run python hackathon/generate_transactions.py
    uv run python hackathon/generate_transactions.py --dry-run
"""

import json
import logging
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    SerializationContext,
    MessageField,
    StringSerializer,
)
from rich.console import Console
from rich.progress import Progress, SpinnerColumn, BarColumn, TextColumn
from rich.table import Table

from scripts.common.cloud_detection import auto_detect_cloud_provider
from scripts.common.terraform import extract_kafka_credentials, get_project_root

console = Console()

TOPIC = "transactions"
WINDOW_SIZE_MS = 5 * 60 * 1000
NUM_WINDOWS = 288

VALUE_SCHEMA_STR = json.dumps({
    "type": "record",
    "name": "transactions_value",
    "namespace": "org.apache.flink.avro.generated.record",
    "fields": [
        {"name": "transaction_id", "type": "string"},
        {"name": "account_id", "type": "string"},
        {"name": "merchant_name", "type": "string"},
        {"name": "merchant_category", "type": "string"},
        {"name": "amount", "type": "double"},
        {"name": "currency", "type": "string"},
        {"name": "location_city", "type": "string"},
        {"name": "location_country", "type": "string"},
        {"name": "is_online", "type": "boolean"},
        {
            "name": "transaction_ts",
            "type": {"type": "long", "logicalType": "timestamp-millis"},
        },
    ],
})

CATEGORIES = {
    "grocery":       {"count": 15, "avg": 47.0, "std": 22.0},
    "dining":        {"count": 10, "avg": 34.0, "std": 15.0},
    "fuel":          {"count": 8,  "avg": 58.0, "std": 18.0},
    "electronics":   {"count": 5,  "avg": 125.0, "std": 55.0},
    "online_retail": {"count": 12, "avg": 68.0, "std": 32.0},
    "travel":        {"count": 3,  "avg": 260.0, "std": 110.0},
    "entertainment": {"count": 7,  "avg": 32.0, "std": 14.0},
}

HOUR_MULTIPLIER = {
    0: 0.20, 1: 0.15, 2: 0.10, 3: 0.10, 4: 0.15, 5: 0.30,
    6: 0.50, 7: 0.70, 8: 0.90, 9: 1.00, 10: 1.10, 11: 1.20,
    12: 1.35, 13: 1.20, 14: 1.00, 15: 1.00, 16: 1.10, 17: 1.30,
    18: 1.40, 19: 1.30, 20: 1.10, 21: 0.90, 22: 0.60, 23: 0.40,
}

CITIES = [
    ("Toronto", "CA"), ("Montreal", "CA"), ("Vancouver", "CA"),
    ("Calgary", "CA"), ("Ottawa", "CA"), ("Mississauga", "CA"),
    ("Edmonton", "CA"), ("Winnipeg", "CA"), ("Hamilton", "CA"),
]

MERCHANTS = {
    "grocery": ["Metro", "Loblaws", "Sobeys", "NoFrills", "FreshCo", "Costco", "Walmart"],
    "dining": ["Tim Hortons", "Starbucks", "McDonalds", "Boston Pizza", "Swiss Chalet", "A&W"],
    "fuel": ["Petro-Canada", "Shell", "Esso", "Canadian Tire Gas", "Ultramar"],
    "electronics": ["Best Buy", "The Source", "Canada Computers", "Amazon.ca", "Staples"],
    "online_retail": ["Amazon.ca", "Shopify Store", "Etsy", "Wayfair", "eBay.ca", "Alibaba"],
    "travel": ["Air Canada", "WestJet", "Marriott", "Hilton", "Expedia", "Booking.com"],
    "entertainment": ["Cineplex", "TicketMaster", "Spotify", "Netflix", "Steam", "PlayStation"],
}

FRAUD_WINDOW = NUM_WINDOWS - 2
FRAUD_CATEGORY = "electronics"
FRAUD_TXN_COUNT = 280
FRAUD_ACCOUNTS = [f"ACCT-{45000 + i}" for i in range(12)]
COMPROMISED_MERCHANT = "Canada Computers - Yonge St"
CARD_TEST_AMOUNTS = [0.50, 1.00, 1.25, 1.50, 1.75, 2.00]


def get_hour_from_window(window_start_ms):
    dt = datetime.fromtimestamp(window_start_ms / 1000, tz=timezone.utc)
    return dt.hour


def generate_transactions():
    now_ms = int(time.time() * 1000)
    aligned_end = (now_ms // WINDOW_SIZE_MS) * WINDOW_SIZE_MS
    aligned_start = aligned_end - (NUM_WINDOWS * WINDOW_SIZE_MS)

    transactions = []
    txn_id = 1

    for w in range(NUM_WINDOWS):
        window_start = aligned_start + (w * WINDOW_SIZE_MS)
        hour = get_hour_from_window(window_start)
        multiplier = HOUR_MULTIPLIER.get(hour, 1.0)

        for cat, profile in CATEGORIES.items():
            base_count = max(1, int(random.gauss(profile["count"], profile["count"] * 0.15)))
            count = max(1, int(base_count * multiplier))

            for _ in range(count):
                amount = max(0.50, random.gauss(profile["avg"], profile["std"]))
                city, country = random.choice(CITIES)
                merchant = random.choice(MERCHANTS[cat])
                ts = window_start + random.randint(0, WINDOW_SIZE_MS - 1)

                transactions.append({
                    "transaction_id": f"TXN-{txn_id:010d}",
                    "account_id": f"ACCT-{random.randint(1000, 9999)}",
                    "merchant_name": merchant,
                    "merchant_category": cat,
                    "amount": round(amount, 2),
                    "currency": "CAD",
                    "location_city": city,
                    "location_country": country,
                    "is_online": cat in ("online_retail", "entertainment", "travel"),
                    "transaction_ts": ts,
                })
                txn_id += 1

        if w == FRAUD_WINDOW:
            fraud_start = window_start
            for i in range(FRAUD_TXN_COUNT):
                amount = random.choice(CARD_TEST_AMOUNTS)
                ts = fraud_start + random.randint(0, WINDOW_SIZE_MS - 1)
                acct = FRAUD_ACCOUNTS[i % len(FRAUD_ACCOUNTS)]

                transactions.append({
                    "transaction_id": f"TXN-{txn_id:010d}",
                    "account_id": acct,
                    "merchant_name": COMPROMISED_MERCHANT,
                    "merchant_category": FRAUD_CATEGORY,
                    "amount": amount,
                    "currency": "CAD",
                    "location_city": "Toronto",
                    "location_country": "CA",
                    "is_online": True,
                    "transaction_ts": ts,
                })
                txn_id += 1

    watermark_ts = aligned_end + 10_000
    for _ in range(10):
        transactions.append({
            "transaction_id": f"TXN-{txn_id:010d}",
            "account_id": f"ACCT-{random.randint(1000, 9999)}",
            "merchant_name": "Metro",
            "merchant_category": "grocery",
            "amount": 25.00,
            "currency": "CAD",
            "location_city": "Toronto",
            "location_country": "CA",
            "is_online": False,
            "transaction_ts": watermark_ts,
        })
        txn_id += 1

    transactions.sort(key=lambda t: t["transaction_ts"])

    start_dt = datetime.fromtimestamp(aligned_start / 1000, tz=timezone.utc)
    end_dt = datetime.fromtimestamp(aligned_end / 1000, tz=timezone.utc)
    fraud_dt = datetime.fromtimestamp(
        (aligned_start + FRAUD_WINDOW * WINDOW_SIZE_MS) / 1000, tz=timezone.utc
    )

    console.print(f"\n[bold green]Generated {len(transactions):,} transactions[/bold green]")
    console.print(f"  Time range: {start_dt:%Y-%m-%d %H:%M} to {end_dt:%H:%M} UTC")
    console.print(f"  Fraud spike: {FRAUD_TXN_COUNT} card-testing txns at [bold red]{COMPROMISED_MERCHANT}[/bold red] ({fraud_dt:%H:%M} UTC)")
    console.print(f"  Compromised accounts: {len(FRAUD_ACCOUNTS)} cards cycling amounts {CARD_TEST_AMOUNTS}")

    return transactions


def purge_topic(admin_config, topic):
    from confluent_kafka.admin import OffsetSpec
    from confluent_kafka import TopicPartition

    admin = AdminClient(admin_config)
    try:
        metadata = admin.list_topics(topic=topic, timeout=10)
        if topic not in metadata.topics:
            return
        partition_ids = list(metadata.topics[topic].partitions.keys())
        tps = [TopicPartition(topic, p) for p in partition_ids]
        futures = admin.list_offsets({tp: OffsetSpec.latest() for tp in tps})
        delete_offsets = {}
        for tp, future in futures.items():
            result = future.result()
            if result.offset > 0:
                delete_offsets[tp] = TopicPartition(tp.topic, tp.partition, result.offset)
        if delete_offsets:
            del_futures = admin.delete_records(delete_offsets)
            for tp, future in del_futures.items():
                future.result()
            console.print(f"[yellow]Purged existing data from '{topic}'[/yellow]")
    except Exception as e:
        console.print(f"[yellow]Could not purge topic: {e}[/yellow]")


def publish(transactions, credentials, dry_run=False):
    sr_client = SchemaRegistryClient({
        "url": credentials["schema_registry_url"],
        "basic.auth.user.info": f"{credentials['schema_registry_api_key']}:{credentials['schema_registry_api_secret']}",
    })

    value_serializer = AvroSerializer(sr_client, VALUE_SCHEMA_STR)
    key_serializer = StringSerializer("utf_8")

    producer_config = {
        "bootstrap.servers": credentials["bootstrap_servers"],
        "sasl.mechanisms": "PLAIN",
        "security.protocol": "SASL_SSL",
        "sasl.username": credentials["kafka_api_key"],
        "sasl.password": credentials["kafka_api_secret"],
        "linger.ms": 10,
        "batch.size": 32768,
        "compression.type": "snappy",
    }

    if dry_run:
        console.print(f"\n[bold yellow][DRY RUN] Would publish {len(transactions):,} transactions to '{TOPIC}'[/bold yellow]")
        return

    purge_topic(
        {k: v for k, v in producer_config.items() if k in (
            "bootstrap.servers", "sasl.mechanisms", "security.protocol",
            "sasl.username", "sasl.password",
        )},
        TOPIC,
    )

    producer = Producer(producer_config)
    failed = 0

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
        TextColumn("{task.completed}/{task.total}"),
        console=console,
    ) as progress:
        task = progress.add_task(f"Publishing to '{TOPIC}'", total=len(transactions))

        for i, txn in enumerate(transactions):
            try:
                ctx = SerializationContext(TOPIC, MessageField.VALUE)
                serialized_value = value_serializer(txn, ctx)

                key_ctx = SerializationContext(TOPIC, MessageField.KEY)
                serialized_key = key_serializer(txn["account_id"], key_ctx)

                producer.produce(
                    TOPIC,
                    key=serialized_key,
                    value=serialized_value,
                    partition=0,
                )

                if (i + 1) % 100 == 0:
                    producer.poll(0)
                if (i + 1) % 2000 == 0:
                    producer.flush()
            except Exception as e:
                failed += 1
                if failed <= 5:
                    console.print(f"[red]Error: {e}[/red]")

            progress.update(task, advance=1)

        producer.flush()

    console.print(f"\n[bold green]Published {len(transactions) - failed:,} transactions successfully[/bold green]")
    if failed:
        console.print(f"[red]Failed: {failed}[/red]")


def print_summary(transactions):
    table = Table(title="Transaction Summary by Category")
    table.add_column("Category", style="cyan")
    table.add_column("Count", justify="right")
    table.add_column("Avg Amount", justify="right")
    table.add_column("Total Amount", justify="right")

    from collections import defaultdict
    stats = defaultdict(lambda: {"count": 0, "total": 0.0})
    for t in transactions:
        cat = t["merchant_category"]
        stats[cat]["count"] += 1
        stats[cat]["total"] += t["amount"]

    for cat in sorted(stats.keys()):
        s = stats[cat]
        avg = s["total"] / s["count"] if s["count"] > 0 else 0
        style = "bold red" if cat == FRAUD_CATEGORY else ""
        table.add_row(
            cat,
            f"{s['count']:,}",
            f"${avg:.2f}",
            f"${s['total']:,.2f}",
            style=style,
        )

    console.print(table)


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Generate fraud detection transaction data")
    parser.add_argument("--dry-run", action="store_true", help="Generate data without publishing")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    if args.verbose:
        logging.basicConfig(level=logging.DEBUG)

    console.print("\n[bold cyan]FrostGuard[/bold cyan] [bold]- Autonomous Fraud Detection for Canadian Banking[/bold]")
    console.print("[bold]Transaction Data Generator[/bold]\n")

    console.print("Generating 24 hours of synthetic transactions...")
    transactions = generate_transactions()
    print_summary(transactions)

    cloud_provider = auto_detect_cloud_provider()
    if not cloud_provider:
        console.print("[red]Could not auto-detect cloud provider. Check terraform deployment.[/red]")
        sys.exit(1)

    console.print(f"\nCloud provider: [bold]{cloud_provider.upper()}[/bold]")

    try:
        project_root = get_project_root()
        credentials = extract_kafka_credentials(cloud_provider, project_root)
    except Exception as e:
        console.print(f"[red]Failed to extract credentials: {e}[/red]")
        sys.exit(1)

    console.print(f"Kafka cluster: [bold]{credentials['bootstrap_servers']}[/bold]")

    publish(transactions, credentials, dry_run=args.dry_run)

    console.print("\n[bold green]Next steps:[/bold green]")
    console.print("  1. Open Flink UI: https://confluent.cloud/go/flink")
    console.print(f"  2. Select environment: [bold]streaming-agents-env-696e2978[/bold]")
    console.print("  3. Run the SQL queries from hackathon/flink_queries.sql")
    console.print("  4. Start with the ALTER TABLE to add the watermark\n")


if __name__ == "__main__":
    main()
