#!/usr/bin/env python3
"""Print what Cost Explorer billed for one UTC day, by usage type.

    python bill.py 2026-12-30

Cost Explorer publishes a day's usage with a delay of up to about 24 hours.
Each API call to Cost Explorer costs $0.01.
"""

import datetime
import sys

import boto3

SERVICES = ["Amazon Simple Queue Service", "Amazon Simple Notification Service",
            "Amazon EventBridge", "CloudWatch Events"]


def main(day):
    start = datetime.date.fromisoformat(day)
    ce = boto3.client("ce", region_name="us-east-1")
    r = ce.get_cost_and_usage(
        TimePeriod={"Start": str(start), "End": str(start + datetime.timedelta(days=1))},
        Granularity="DAILY", Metrics=["UsageQuantity", "UnblendedCost"],
        GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}, {"Type": "DIMENSION", "Key": "USAGE_TYPE"}])
    rows = [(g["Keys"][0], g["Keys"][1], float(g["Metrics"]["UsageQuantity"]["Amount"]),
             g["Metrics"]["UsageQuantity"]["Unit"], float(g["Metrics"]["UnblendedCost"]["Amount"]))
            for t in r["ResultsByTime"] for g in t["Groups"]
            if any(k in g["Keys"][0] for k in ("Queue", "Notification", "EventBridge", "Events"))]
    if not rows:
        print("no SQS, SNS or EventBridge usage published for", day, "yet")
    for svc, usage, qty, unit, cost in sorted(rows):
        print(f"{svc[:34]:<34} {usage:<52} {qty:>16,.6f} {unit:<10} ${cost:.6f}")


if __name__ == "__main__":
    main(sys.argv[1])
