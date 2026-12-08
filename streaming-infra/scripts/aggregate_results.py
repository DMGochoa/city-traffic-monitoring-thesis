#!/usr/bin/env python3
import argparse
import csv
from collections import defaultdict
from pathlib import Path
from datetime import datetime


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Aggregate per-producer results into totals.")
    parser.add_argument(
        "--input-dir",
        default="data/results",
        help="Directory containing performance_results_producer_*.csv files.",
    )
    parser.add_argument(
        "--output",
        default="data/results/aggregated_results.csv",
        help="Output CSV path for aggregated results.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    input_dir = Path(args.input_dir)
    output_path = Path(args.output)
    files = sorted(input_dir.glob("performance_results_producer_*.csv"))

    if not files:
        print(f"No per-producer CSV files found in {input_dir}")
        return 1

    # Aggregate by experiment and rate
    agg = defaultdict(lambda: {
        "generated": 0,
        "sent": 0,
        "expected": 0,
        "lag": 0,
        "durations": [],
        "timestamps": [],
        "producers_seen": set(),
        "num_consumers": None,
        "num_producers": None,
    })

    for file_path in files:
        with file_path.open() as f:
            reader = csv.DictReader(f)
            for row in reader:
                try:
                    experiment_id = row.get("Experiment_ID", "").strip()
                    rate = int(float(row.get("Rate", "0") or 0))
                    generated = int(float(row.get("Generated", "0") or 0))
                    sent = int(float(row.get("Sent", "0") or 0))
                    expected = int(float(row.get("Expected", "0") or 0))
                    lag = int(float(row.get("Lag", "0") or 0))
                    duration = float(row.get("Test_Duration", "0") or 0)
                    timestamp = row.get("Timestamp", "")
                    num_consumers = int(float(row.get("Num_Consumers", "0") or 0))
                    num_producers = int(float(row.get("Num_Producers", "0") or 0))
                    producer_instance = str(row.get("Producer_Instance", "")).strip()
                except ValueError:
                    continue

                key = (experiment_id, rate, num_consumers, num_producers)
                item = agg[key]
                item["generated"] += generated
                item["sent"] += sent
                item["expected"] += expected
                item["lag"] += lag
                if duration > 0:
                    item["durations"].append(duration)
                if timestamp:
                    item["timestamps"].append(timestamp)
                if producer_instance:
                    item["producers_seen"].add(producer_instance)
                item["num_consumers"] = num_consumers
                item["num_producers"] = num_producers

    rows = []
    for (experiment_id, rate, num_consumers, num_producers), item in agg.items():
        avg_duration = sum(item["durations"]) / len(item["durations"]) if item["durations"] else 0.0
        total_sent = item["sent"]
        total_expected = item["expected"]
        success_rate = (total_sent / total_expected * 100) if total_expected > 0 else 0.0
        throughput = (total_sent / avg_duration) if avg_duration > 0 else 0.0
        latest_ts = max(item["timestamps"]) if item["timestamps"] else datetime.now().isoformat()
        rows.append({
            "Experiment_ID": experiment_id,
            "Rate": rate,
            "Generated": item["generated"],
            "Sent": total_sent,
            "Expected": total_expected,
            "Success_Rate": f"{success_rate:.2f}%",
            "Throughput": f"{throughput:.2f}",
            "Test_Duration": f"{avg_duration:.2f}",
            "Lag": item["lag"],
            "Timestamp": latest_ts,
            "Num_Consumers": num_consumers,
            "Num_Producers": num_producers,
            "Producers_Reported": len(item["producers_seen"]),
        })

    rows.sort(key=lambda r: (r["Experiment_ID"], r["Num_Consumers"], r["Rate"]))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", newline="") as f:
        fieldnames = [
            "Experiment_ID", "Rate", "Generated", "Sent", "Expected",
            "Success_Rate", "Throughput", "Test_Duration", "Lag", "Timestamp",
            "Num_Consumers", "Num_Producers", "Producers_Reported",
        ]
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Aggregated {len(rows)} rows into {output_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
