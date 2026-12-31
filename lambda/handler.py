"""Load generator that runs inside AWS Lambda, next to the services it measures.

One invocation runs one experiment and returns counts only: API calls made,
messages, bytes and latency percentiles. Every experiment creates its own
resources (prefix "mqbench-") and deletes them before it returns.
"""

import base64
import json
import re
import threading
import time
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

CFG = Config(retries={"total_max_attempts": 1}, max_pool_connections=128,
             connect_timeout=10, read_timeout=60)
THROTTLE = ("Throttl", "TooManyRequests", "RequestLimitExceeded", "SlowDown", "ServiceUnavailable")
P = "mqbench-"

_lock = threading.Lock()
calls = Counter()      # every HTTP request sent, by "service.Operation"
throttled = Counter()  # requests that came back throttled and were sent again


def _count(model, **_):
    with _lock:
        calls[f"{model.service_model.service_name}.{model.name}"] += 1


def client(name):
    c = boto3.client(name, config=CFG)
    c.meta.events.register("before-call", _count)
    return c


def call(fn, **kw):
    """Send one request; resend only when the service throttles it."""
    delay = 0.05
    while True:
        try:
            return fn(**kw)
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if not any(t in code for t in THROTTLE):
                raise
            with _lock:
                throttled[code] += 1
            time.sleep(delay)
            delay = min(delay * 2, 2.0)


def body(size, seed=""):
    """ASCII string of exactly `size` bytes."""
    head = seed[:size]
    return head + "x" * (size - len(head))


def pmap(fn, items, threads):
    with ThreadPoolExecutor(max_workers=threads) as ex:
        return list(ex.map(fn, items))


def pct(values, q):
    if not values:
        return None
    s = sorted(values)
    return round(s[min(len(s) - 1, int(q * len(s)))], 1)


def stats(values):
    return {"n": len(values), "min": pct(values, 0), "p50": pct(values, 0.5),
            "p90": pct(values, 0.9), "p99": pct(values, 0.99), "max": pct(values, 1)}


def queue_policy(arn, account):
    return json.dumps({"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow",
        "Principal": {"Service": ["sns.amazonaws.com", "events.amazonaws.com"]},
        "Action": "sqs:SendMessage", "Resource": arn,
        "Condition": {"StringEquals": {"aws:SourceAccount": account}}}]})


def make_queue(sqs, name, account=None, fifo=False, max_size=1048576):
    attrs = {"MaximumMessageSize": str(max_size)}
    if fifo:
        name += ".fifo"
        attrs.update({"FifoQueue": "true", "ContentBasedDeduplication": "false"})
    url = call(sqs.create_queue, QueueName=name, Attributes=attrs)["QueueUrl"]
    arn = call(sqs.get_queue_attributes, QueueUrl=url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]
    if account:
        call(sqs.set_queue_attributes, QueueUrl=url, Attributes={"Policy": queue_policy(arn, account)})
    return url, arn


def visible(sqs, url):
    a = call(sqs.get_queue_attributes, QueueUrl=url,
             AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
    return int(a["ApproximateNumberOfMessages"]) + int(a["ApproximateNumberOfMessagesNotVisible"])


def wait_visible(sqs, url, want, timeout=120):
    """Poll the queue depth until `want` messages arrived or it stops growing."""
    end, seen = time.time() + timeout, 0
    while time.time() < end:
        seen = visible(sqs, url)
        if seen >= want:
            break
        time.sleep(3)
    return seen


# --------------------------------------------------------------------------- SQS

def exp_sqs(p, ctx):
    """Send n messages of `size` bytes, optionally receive and delete them."""
    sqs = client("sqs")
    n, size, batch = p["n"], p["size"], p.get("batch", 1)
    recv, threads = p.get("receive", "none"), p.get("threads", 32)
    fifo, group = p.get("fifo", False), p.get("group", False)
    url, _ = make_queue(sqs, P + uuid.uuid4().hex[:8], fifo=fifo)
    payload = body(size)
    t0 = time.time()

    def extra(i):
        e = {}
        if fifo or group:
            e["MessageGroupId"] = f"g{i % 100}"
        if fifo:
            e["MessageDeduplicationId"] = uuid.uuid4().hex
        return e

    def send_one(i):
        call(sqs.send_message, QueueUrl=url, MessageBody=payload, **extra(i))

    def send_batch(b):
        entries = [{"Id": str(k), "MessageBody": payload, **extra(b * batch + k)} for k in range(batch)]
        r = call(sqs.send_message_batch, QueueUrl=url, Entries=entries)
        return len(r.get("Failed", []))

    failed = 0
    if batch == 1:
        pmap(send_one, range(n), threads)
    else:
        failed = sum(pmap(send_batch, range(n // batch), threads))
    send_s = time.time() - t0

    received = deleted = 0
    if recv != "none":
        got = Counter()
        stop = threading.Event()
        per_call = 1 if recv == "single" else 10

        def worker(_):
            idle = 0
            while not stop.is_set() and idle < 5:
                r = call(sqs.receive_message, QueueUrl=url, MaxNumberOfMessages=per_call, WaitTimeSeconds=1)
                msgs = r.get("Messages", [])
                if not msgs:
                    idle += 1
                    continue
                idle = 0
                if recv == "single":
                    for m in msgs:
                        call(sqs.delete_message, QueueUrl=url, ReceiptHandle=m["ReceiptHandle"])
                else:
                    call(sqs.delete_message_batch, QueueUrl=url, Entries=[
                        {"Id": str(k), "ReceiptHandle": m["ReceiptHandle"]} for k, m in enumerate(msgs)])
                with _lock:
                    got["received"] += len(msgs)
                    if got["received"] >= n:
                        stop.set()

        pmap(worker, range(threads), threads)
        received = deleted = got["received"]

    call(sqs.delete_queue, QueueUrl=url)
    return {"messages": n, "size": size, "batch": batch, "failed_entries": failed,
            "received": received, "deleted": deleted, "send_seconds": round(send_s, 1)}


def exp_sqs_empty(p, ctx):
    """Ask an empty queue for messages n times."""
    sqs = client("sqs")
    url, _ = make_queue(sqs, P + uuid.uuid4().hex[:8])
    pmap(lambda _: call(sqs.receive_message, QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=0),
         range(p["n"]), p.get("threads", 32))
    call(sqs.delete_queue, QueueUrl=url)
    return {"empty_receives": p["n"]}


# --------------------------------------------------------------------------- SNS

def exp_sns(p, ctx):
    """Publish n messages of `size` bytes to a standard topic.

    With subscribe=True an SQS queue is subscribed (raw delivery) and nobody
    reads it, so any SQS request on the bill comes from the delivery itself.
    """
    sns, sqs = client("sns"), client("sqs")
    n, size, batch, threads = p["n"], p["size"], p.get("batch", 1), p.get("threads", 16)
    account = ctx.invoked_function_arn.split(":")[4]
    topic = call(sns.create_topic, Name=P + uuid.uuid4().hex[:8])["TopicArn"]
    if size > 262144:
        call(sns.set_topic_attributes, TopicArn=topic, AttributeName="MaximumMessageSize", AttributeValue="1048576")
    url = None
    if p.get("subscribe"):
        url, arn = make_queue(sqs, P + uuid.uuid4().hex[:8], account=account)
        call(sns.subscribe, TopicArn=topic, Protocol="sqs", Endpoint=arn,
             Attributes={"RawMessageDelivery": "true" if p.get("raw", True) else "false"})
        time.sleep(15)
    payload = body(size)
    t0 = time.time()

    def pub_one(_):
        call(sns.publish, TopicArn=topic, Message=payload)

    def pub_batch(_):
        r = call(sns.publish_batch, TopicArn=topic, PublishBatchRequestEntries=[
            {"Id": str(k), "Message": payload} for k in range(batch)])
        return len(r.get("Failed", []))

    failed = 0
    if batch == 1:
        pmap(pub_one, range(n), threads)
    else:
        failed = sum(pmap(pub_batch, range(n // batch), threads))
    out = {"messages": n, "size": size, "batch": batch, "failed_entries": failed,
           "publish_seconds": round(time.time() - t0, 1)}
    if url:
        out["arrived_in_queue"] = wait_visible(sqs, url, n)
        call(sqs.delete_queue, QueueUrl=url)
    call(sns.delete_topic, TopicArn=topic)
    return out


# ---------------------------------------------------------- EventBridge, classic bus

def classic_entry(size, bus, seed=""):
    """PutEvents entry whose documented size (Source + DetailType + Detail) is `size` bytes."""
    source, dtype = "mqbench", "m"
    overhead = len(source) + len(dtype) + len('{"p":""}')
    return {"EventBusName": bus, "Source": source, "DetailType": dtype,
            "Detail": json.dumps({"p": body(size - overhead, seed)}, separators=(",", ":"))}


def exp_eb_classic(p, ctx):
    """Put n events of `size` bytes on a classic custom bus (optionally through a rule to SQS)."""
    ev, sqs = client("events"), client("sqs")
    n, size, batch, threads = p["n"], p["size"], p.get("batch", 1), p.get("threads", 8)
    account = ctx.invoked_function_arn.split(":")[4]
    bus = P + uuid.uuid4().hex[:8]
    call(ev.create_event_bus, Name=bus)
    url = None
    if p.get("target"):
        url, arn = make_queue(sqs, P + uuid.uuid4().hex[:8], account=account)
        call(ev.put_rule, Name="all", EventBusName=bus, EventPattern=json.dumps({"source": ["mqbench"]}))
        call(ev.put_targets, Rule="all", EventBusName=bus, Targets=[{"Id": "q", "Arn": arn, "InputPath": "$.detail"}])
        time.sleep(60)
    entry = classic_entry(size, bus)
    t0 = time.time()

    def put(_):
        r = call(ev.put_events, Entries=[entry] * batch)
        return r.get("FailedEntryCount", 0)

    failed = sum(pmap(put, range(n // batch), threads))
    out = {"messages": n, "size": size, "batch": batch, "failed_entries": failed,
           "put_seconds": round(time.time() - t0, 1)}
    if url:
        out["arrived_in_queue"] = wait_visible(sqs, url, n)
        call(ev.remove_targets, Rule="all", EventBusName=bus, Ids=["q"])
        call(ev.delete_rule, Name="all", EventBusName=bus)
        call(sqs.delete_queue, QueueUrl=url)
    call(ev.delete_event_bus, Name=bus)
    return out


# ------------------------------------------------------------- EventBridge, new bus

def v2_bus(v2):
    arn = call(v2.create_event_bus, Name=P + uuid.uuid4().hex[:8])["EventBusArn"]
    for _ in range(60):
        d = call(v2.describe_event_bus, EventBusArn=arn)
        if d.get("State", d.get("Status")) in ("ACTIVE", None):
            break
        time.sleep(2)
    return arn


def v2_subscriber(v2, bus, queue_arn, role, max_batch=None):
    kw = {}
    if max_batch:
        kw["BatchConfiguration"] = {"MaxBatchSize": max_batch}
    arn = call(v2.create_subscriber, Name="q", EventBusArn=bus, Type="UNORDERED", State="RUNNING",
               InvokeConfiguration={"RoleArn": role, "TargetArn": queue_arn}, **kw)["SubscriberArn"]
    for _ in range(90):
        d = call(v2.describe_subscriber, SubscriberArn=arn)
        if d.get("Status", d.get("State")) in ("ACTIVE", "RUNNING"):
            break
        time.sleep(2)
    return arn


def exp_eb_v2(p, ctx):
    """Publish n events of `size` bytes to the new bus (PutRawEvents, or PutEvents with api="events")."""
    v2, sqs = client("eventbridgev2"), client("sqs")
    n, size, batch, threads = p["n"], p["size"], p.get("batch", 1), p.get("threads", 8)
    bus = v2_bus(v2)
    url = sub = None
    if p.get("target"):
        url, qarn = make_queue(sqs, P + uuid.uuid4().hex[:8])
        sub = v2_subscriber(v2, bus, qarn, p["role"])
        time.sleep(30)
    raw = body(size).encode()
    if p.get("api") == "events":
        e = classic_entry(size, "")
        entry = {"Source": e["Source"], "DetailType": e["DetailType"], "Detail": e["Detail"]}
        api = v2.put_events
    else:
        entry = {"Data": raw, "SystemMetadata": {"ContentType": "application/octet-stream"}}
        api = v2.put_raw_events
    codes, attempts = Counter(), Counter()

    def put(_):
        """Publish one batch; entries the bus rejects are sent again until all are accepted."""
        left, delay = batch, 0.05
        while left:
            r = call(api, EventBusArn=bus, Entries=[entry] * left)
            bad = [x.get("ErrorCode") for x in r.get("Entries", []) if x.get("ErrorCode")]
            with _lock:
                attempts["entries_sent"] += left
                for c in bad:
                    codes[c] += 1
            left = len(bad)
            if left:
                time.sleep(delay)
                delay = min(delay * 2, 2.0)

    t0 = time.time()
    pmap(put, range(n // batch), threads)
    out = {"messages": n, "size": size, "batch": batch, "accepted": n,
           "entries_sent_including_resends": attempts["entries_sent"], "rejected_entries": dict(codes),
           "payload_bytes": n * size, "put_seconds": round(time.time() - t0, 1)}
    if url:
        out["arrived_in_queue"] = wait_visible(sqs, url, n, timeout=180)
        call(v2.delete_subscriber, SubscriberArn=sub)
        time.sleep(5)
        call(sqs.delete_queue, QueueUrl=url)
    call(v2.delete_event_bus, EventBusArn=bus)
    return out


# ------------------------------------------------------------------- latency lab

T0 = re.compile(r'"t0\\?":\\?"([0-9.]+)')
IDX = re.compile(r'"i\\?":\\?"(-?[0-9]+)')


def exp_latency(p, ctx):
    """Send small messages down each path into its own queue; time the hop.

    enqueue_ms = SentTimestamp of the target queue minus the moment the
    producer called the API. end_to_end_ms = moment a long-polling consumer
    in the same function got the message minus the same start.
    """
    n, gap, warm = p.get("n", 300), p.get("gap", 0.2), p.get("warmup", 20)
    account = ctx.invoked_function_arn.split(":")[4]
    sqs, sns, ev, v2 = client("sqs"), client("sns"), client("events"), client("eventbridgev2")
    paths = p.get("paths", ["sqs", "sqs_fifo", "sns", "eb_classic", "eb_v2"])
    q, cleanup, send = {}, [], {}
    tag = uuid.uuid4().hex[:6]

    def msg(i):
        # strings, because EventBridge rewrites large numbers in scientific notation
        return json.dumps({"i": str(i), "t0": f"{time.time() * 1000:.3f}", "pad": "x" * 900}, separators=(",", ":"))

    if "sqs" in paths:
        q["sqs"], _ = make_queue(sqs, f"{P}{tag}-direct")
        send["sqs"] = lambda i: sqs.send_message(QueueUrl=q["sqs"], MessageBody=msg(i))
    if "sqs_fifo" in paths:
        q["sqs_fifo"], _ = make_queue(sqs, f"{P}{tag}-fifo", fifo=True)
        send["sqs_fifo"] = lambda i: sqs.send_message(QueueUrl=q["sqs_fifo"], MessageBody=msg(i),
                                                      MessageGroupId="g", MessageDeduplicationId=uuid.uuid4().hex)
    if "sns" in paths:
        q["sns"], arn = make_queue(sqs, f"{P}{tag}-sns", account=account)
        topic = call(sns.create_topic, Name=f"{P}{tag}")["TopicArn"]
        call(sns.subscribe, TopicArn=topic, Protocol="sqs", Endpoint=arn, Attributes={"RawMessageDelivery": "true"})
        cleanup.append(lambda: sns.delete_topic(TopicArn=topic))
        send["sns"] = lambda i: sns.publish(TopicArn=topic, Message=msg(i))
    if "eb_classic" in paths:
        q["eb_classic"], arn = make_queue(sqs, f"{P}{tag}-ebc", account=account)
        bus = f"{P}{tag}"
        call(ev.create_event_bus, Name=bus)
        call(ev.put_rule, Name="all", EventBusName=bus, EventPattern=json.dumps({"source": ["mqbench"]}))
        call(ev.put_targets, Rule="all", EventBusName=bus, Targets=[{"Id": "q", "Arn": arn, "InputPath": "$.detail"}])
        cleanup += [lambda: ev.remove_targets(Rule="all", EventBusName=bus, Ids=["q"]),
                    lambda: ev.delete_rule(Name="all", EventBusName=bus),
                    lambda: ev.delete_event_bus(Name=bus)]
        send["eb_classic"] = lambda i: ev.put_events(Entries=[{
            "EventBusName": bus, "Source": "mqbench", "DetailType": "m", "Detail": msg(i)}])
    if "eb_v2" in paths:
        q["eb_v2"], arn = make_queue(sqs, f"{P}{tag}-ebv2")
        bus2 = v2_bus(v2)
        sub = v2_subscriber(v2, bus2, arn, p["role"], max_batch=p.get("v2_max_batch"))
        cleanup += [lambda: v2.delete_subscriber(SubscriberArn=sub), lambda: time.sleep(5),
                    lambda: v2.delete_event_bus(EventBusArn=bus2)]
        send["eb_v2"] = lambda i: v2.put_raw_events(EventBusArn=bus2, Entries=[{
            "Data": msg(i).encode(), "SystemMetadata": {"ContentType": "application/json"}}])

    time.sleep(p.get("settle", 60))
    rows = {k: {} for k in q}   # path -> i -> [t0, ack, sent_ts, recv_ts]
    samples, stop = {}, threading.Event()

    def consume(path):
        while not stop.is_set():
            r = sqs.receive_message(QueueUrl=q[path], MaxNumberOfMessages=10, WaitTimeSeconds=2,
                                    MessageSystemAttributeNames=["SentTimestamp"])
            now = time.time() * 1000
            msgs = r.get("Messages", [])
            for m in msgs:
                samples.setdefault(path, m["Body"][:400])
                tm, im = T0.search(m["Body"]), IDX.search(m["Body"])
                t0 = float(tm.group(1)) if tm else None
                if t0 is None or im is None:
                    continue
                rows[path].setdefault(int(im.group(1)), {}).update(
                    {"t0": t0, "sent": int(m["Attributes"]["SentTimestamp"]), "recv": now})
            if msgs:
                sqs.delete_message_batch(QueueUrl=q[path], Entries=[
                    {"Id": str(k), "ReceiptHandle": m["ReceiptHandle"]} for k, m in enumerate(msgs)])

    def produce(path):
        errors = 0
        for i in range(-warm, n):
            a = time.time()
            try:
                send[path](i)
                rows[path].setdefault(i, {})["ack"] = (time.time() - a) * 1000
            except Exception:
                errors += 1
            time.sleep(max(0, gap - (time.time() - a)))
        return errors

    consumers = [threading.Thread(target=consume, args=(k,), daemon=True) for k in q]
    for t in consumers:
        t.start()
    with ThreadPoolExecutor(max_workers=len(q)) as ex:
        errors = dict(zip(q, ex.map(produce, list(q))))
    time.sleep(p.get("drain", 20))
    stop.set()
    for t in consumers:
        t.join(timeout=5)

    out = {}
    for path, r in rows.items():
        done = [v for i, v in r.items() if i >= 0 and "sent" in v]
        out[path] = {
            "sent": n, "arrived": len(done), "send_errors": errors[path],
            "api_call_ms": stats([v["ack"] for i, v in r.items() if i >= 0 and "ack" in v]),
            "enqueue_ms": stats([v["sent"] - v["t0"] for v in done]),
            "end_to_end_ms": stats([v["recv"] - v["t0"] for v in done]),
            "sample_body": samples.get(path, ""),
        }
    for url in q.values():
        try:
            sqs.delete_queue(QueueUrl=url)
        except Exception:
            pass
    for fn in cleanup:
        try:
            fn()
        except Exception as e:
            out.setdefault("cleanup_errors", []).append(str(e)[:120])
    return out


EXPERIMENTS = {"sqs": exp_sqs, "sqs_empty": exp_sqs_empty, "sns": exp_sns,
               "eb_classic": exp_eb_classic, "eb_v2": exp_eb_v2, "latency": exp_latency}


def handler(event, context):
    calls.clear()
    throttled.clear()
    started = time.time()
    try:
        result = EXPERIMENTS[event["experiment"]](event.get("params", {}), context)
        error = None
    except Exception as e:  # report instead of letting Lambda retry the run
        result, error = {}, f"{type(e).__name__}: {str(e)[:300]}"
    return {"experiment": event["experiment"], "params": {k: v for k, v in event.get("params", {}).items() if k != "role"},
            "result": result, "error": error, "api_calls": dict(calls), "throttled_resends": dict(throttled),
            "seconds": round(time.time() - started, 1)}
