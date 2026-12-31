#!/usr/bin/env python3
"""Price one million messages on SQS, SNS and both EventBridge buses.

    python mqcost.py                 # table for 1 KB to 1 MiB
    python mqcost.py --size 200000   # one size, in bytes
    python mqcost.py --publish       # producer side only
    python mqcost.py --s3            # body in S3 and a pointer in the message, against the body inline
    python mqcost.py --breakeven     # where MSK Serverless and Kinesis catch up

us-east-1 list prices from prices.json, free tiers ignored. No AWS access needed.
"""

import argparse
import json
import math
import pathlib

P = json.loads((pathlib.Path(__file__).parent / "prices.json").read_text())
CHUNK = P["chunk_bytes"]
M = 1_000_000


GIB = 2 ** 30          # the bill counts the per-GB bus in binary gigabytes
RECEIVE_OVERHEAD = 1024  # a receive returns the body plus ids and a receipt handle; exact size not published
ENVELOPE = 1024        # the per-GB bus delivered 1 KiB more than it ingested in every measured run


def chunks(size):
    return max(1, math.ceil(size / CHUNK))


def sqs_consumer(size, batch=1, price=None):
    """Receive and delete one million messages.

    The bill showed a receive charged by the 64 KiB chunks of what it returns:
    a 262,144-byte body came back as five requests, ten 1 KiB bodies as one.
    """
    price = price or P["sqs"]["standard_per_million_requests"]
    receive = chunks((size + RECEIVE_OVERHEAD) * batch) / batch
    delete = 1 / batch
    return (receive + delete) * price


def sqs_send(size, batch=1, price=None):
    """A batch is chunked as one payload: ten 100 KiB messages were billed as 16 requests."""
    price = price or P["sqs"]["standard_per_million_requests"]
    return chunks(size * batch) / batch * price


def delivery_into_sqs(size):
    """SNS and EventBridge deliveries are billed to the queue as SQS requests (measured at 1 KiB)."""
    return chunks(size) * P["sqs"]["standard_per_million_requests"]


def bus_gb(size):
    """Per-GB bus: every event is rounded up to a full KiB, and the delivered copy carries an envelope."""
    ingress = math.ceil(size / 1024) * 1024 * M / GIB
    egress = math.ceil((size + ENVELOPE) / 1024) * 1024 * M / GIB
    return ingress, egress


def publish_only(size, batch=1):
    ingress, _ = bus_gb(size)
    return {
        "SQS": sqs_send(size, batch),
        "SNS": chunks(size * batch) / batch * P["sns"]["standard_per_million_requests"],
        "EventBridge classic": chunks(size) * P["eventbridge_classic"]["custom_events_per_million_chunks"],
        "EventBridge per-GB bus": ingress * P["eventbridge_bus"]["ingress_per_gb"],
    }


def routes(size, batch=1):
    ingress, egress = bus_gb(size)
    consumer = sqs_consumer(size, batch)
    return {
        "SQS standard": sqs_send(size, batch) + consumer,
        "SQS FIFO": sqs_send(size, batch, P["sqs"]["fifo_per_million_requests"])
        + sqs_consumer(size, batch, P["sqs"]["fifo_per_million_requests"]),
        "SNS to one SQS queue": chunks(size * batch) / batch * P["sns"]["standard_per_million_requests"]
        + delivery_into_sqs(size) + consumer,
        "EventBridge classic bus to SQS": chunks(size) * P["eventbridge_classic"]["custom_events_per_million_chunks"]
        + delivery_into_sqs(size) + consumer,
        "EventBridge bus (per GB) to SQS": ingress * P["eventbridge_bus"]["ingress_per_gb"]
        + egress * P["eventbridge_bus"]["egress_per_gb"] + delivery_into_sqs(size + ENVELOPE) + consumer,
    }


SHORT = {"SQS standard": "SQS", "SQS FIFO": "SQS FIFO", "SNS to one SQS queue": "SNS > SQS",
         "EventBridge classic bus to SQS": "EB classic > SQS", "EventBridge bus (per GB) to SQS": "EB per-GB > SQS"}


def one(size, batch):
    print(f"One million messages of {size:,} bytes, batch size {batch}, one consumer reading from SQS")
    for name, usd in sorted(routes(size, batch).items(), key=lambda kv: kv[1]):
        print(f"  ${usd:>8.2f}  {name}")


def table(sizes, batch):
    names = list(routes(1024))
    print(f"USD per million messages, one consumer reading from SQS, batch size {batch}")
    print(f"{'bytes':>10}" + "".join(f"{SHORT[n]:>18}" for n in names))
    for s in sizes:
        if s * batch > 1048576:
            continue
        r = routes(s, batch)
        print(f"{s:>10,}" + "".join(f"{r[n]:>18.2f}" for n in names))


def publish_table(sizes):
    names = list(publish_only(1024))
    print("USD to publish one million messages, producer side only")
    print(f"{'bytes':>10}" + "".join(f"{n:>24}" for n in names))
    for s in sizes:
        r = publish_only(s)
        print(f"{s:>10,}" + "".join(f"{r[n]:>24.2f}" for n in names))


def s3_table():
    """Claim check: one S3 PUT by the producer, one GET by the consumer, a 1 KiB pointer in the message.

    Storage and data transfer are left out; delete the objects with a lifecycle rule, which is free.
    """
    s3 = P["s3"]["put_per_million_requests"] + P["s3"]["get_per_million_requests"]
    names = list(routes(1024))
    print(f"USD per million messages, full cycle with one consumer: body inline / body in S3 (+${s3:.2f})")
    print(f"{'bytes':>10}" + "".join(f"{SHORT[n]:>22}" for n in names))
    pointer = routes(1024)
    for size in (65536, 131072, 262144, 524288, 1048576 - 4096):
        r = routes(size)
        print(f"{size:>10,}" + "".join(f"{r[n]:>10.2f} /{pointer[n] + s3:>9.2f}" for n in names))


def breakeven():
    hours = 730
    print("Monthly cost at 1 KB per message, one consumer")
    print(f"{'msg/s':>8} {'million/mo':>11} {'SQS':>10} {'SQS batch 10':>13} {'MSK Serverless':>15} {'Kinesis on-demand':>18}")
    for rate in (1, 10, 50, 100, 200, 500, 1000, 5000):
        mm = rate * 3600 * hours / M
        gb = mm  # one million messages of 1 KB is one GB (decimal), close enough for a list-price estimate
        sqs = mm * routes(1024)["SQS standard"]
        sqsb = mm * routes(1024, 10)["SQS standard"]
        msk = 0.75 * hours + 0.0015 * hours * 3 + gb * (0.10 + 0.05)
        kinesis = 0.04 * hours + gb * (0.08 + 0.04)
        print(f"{rate:>8,} {mm:>11,.1f} {sqs:>10,.2f} {sqsb:>13,.2f} {msk:>15,.2f} {kinesis:>18,.2f}")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--size", type=int)
    ap.add_argument("--batch", type=int, default=1)
    ap.add_argument("--breakeven", action="store_true")
    ap.add_argument("--publish", action="store_true")
    ap.add_argument("--s3", action="store_true")
    a = ap.parse_args()
    SIZES = [1024, 4096, 16384, 65536, 65537, 262144, 1048576]
    if a.breakeven:
        breakeven()
    elif a.s3:
        s3_table()
    elif a.publish:
        publish_table(SIZES)
    elif a.size:
        one(a.size, a.batch)
    else:
        table(SIZES, a.batch)
