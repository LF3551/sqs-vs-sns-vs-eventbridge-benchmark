#!/usr/bin/env python3
"""Turn the run's own call counts (out/*.json) into the billed units the price pages predict.

Rule under test: every 64 KB chunk of a request payload is one billed request
(SQS, SNS, classic EventBridge bus). The new EventBridge bus bills bytes.
Compare the output with `python bill.py <day>`.
"""

import glob
import json
import math
import pathlib

CHUNK = 65536
HERE = pathlib.Path(__file__).parent


def chunks(size):
    return max(1, math.ceil(size / CHUNK))


def predict(d):
    p, calls, r = d["params"], d["api_calls"], d["result"]
    size, batch, n = p.get("size", 0), p.get("batch", 1), p.get("n", 0)
    sqs_admin = sum(v for k, v in calls.items() if k.startswith("sqs.") and k.split(".")[1] in (
        "CreateQueue", "GetQueueAttributes", "SetQueueAttributes", "DeleteQueue"))
    sns_admin = sum(v for k, v in calls.items() if k.startswith("sns.") and "Publish" not in k)
    out = {}
    if d["experiment"] == "sqs":
        sends = calls.get("sqs.SendMessage", 0) + calls.get("sqs.SendMessageBatch", 0)
        per_send = chunks(size * batch)
        received = r.get("received", 0)
        recv_calls = calls.get("sqs.ReceiveMessage", 0)
        deletes = calls.get("sqs.DeleteMessage", 0) + calls.get("sqs.DeleteMessageBatch", 0)
        full = received // (10 if p.get("receive") == "batch" else 1) if received else 0
        base = sends * per_send + deletes + sqs_admin
        out["sqs requests if a receive is 1 request"] = base + recv_calls
        if received:
            # receives that returned messages carry their payload back
            per_recv = chunks(size * (10 if p.get("receive") == "batch" else 1))
            out["sqs requests if a receive is billed by chunk"] = base + recv_calls - full + full * per_recv
        if p.get("group"):
            out["sqs fair-queue requests"] = sends
        if batch > 1:
            out["sqs requests if each message in a batch were chunked alone"] = (
                sends * batch * chunks(size) + deletes + sqs_admin + recv_calls)
    elif d["experiment"] == "sqs_empty":
        out["sqs requests"] = calls["sqs.ReceiveMessage"] + sqs_admin
    elif d["experiment"] == "sns":
        out["sns requests, per message and chunk"] = n * chunks(size) + sns_admin
        if batch > 1:
            out["sns requests if a batch were one request"] = n // batch + sns_admin
        if p.get("subscribe"):
            out["sqs requests if the delivery is free"] = sqs_admin
            out["sqs requests if the delivery is billed"] = sqs_admin + n
    elif d["experiment"] == "eb_classic":
        out["eventbridge 64K chunks, per entry"] = n * chunks(size)
        if batch > 1:
            out["eventbridge 64K chunks if a request were chunked as a whole"] = (n // batch) * chunks(size * batch)
        if p.get("target"):
            out["sqs requests if the delivery is free"] = sqs_admin
            out["sqs requests if the delivery is billed"] = sqs_admin + n
    elif d["experiment"] == "eb_v2":
        accepted = r.get("accepted", n - r.get("failed_entries", 0))
        raw = accepted * size
        out["new bus ingress GB, exact bytes"] = round(raw / 1e9, 6)
        out["new bus ingress GB, each event rounded up to 1,000 bytes"] = round(accepted * math.ceil(size / 1000) * 1000 / 1e9, 6)
        out["new bus ingress GB, each event rounded up to 1,024 bytes"] = round(accepted * math.ceil(size / 1024) * 1024 / 1e9, 6)
        if p.get("target"):
            out["sqs requests if the delivery is free"] = sqs_admin
            out["sqs requests if the delivery is billed per message"] = sqs_admin + n
    return out


for f in sorted(glob.glob(str(HERE / "out" / "*.json"))):
    d = json.loads(pathlib.Path(f).read_text())
    if d["label"].startswith(("smoke", "latency")) or d.get("error"):
        continue
    print(f"{d['label']}  [{d['region']}]  n={d['params'].get('n')} size={d['params'].get('size')} batch={d['params'].get('batch', 1)}")
    for k, v in predict(d).items():
        print(f"    {k:<62} {v:>12,}")
