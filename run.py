#!/usr/bin/env python3
"""Deploy the load generator, run the plan, collect counts, clean up.

    python run.py setup                 # two IAM roles
    python run.py deploy                # one Lambda function per Region in plan.json
    python run.py run [label ...]       # run all experiments, or only the named ones
    python run.py sweep                 # delete anything named mqbench-* that is left
    python run.py teardown              # sweep + delete functions, log groups and roles

Reads credentials from the usual AWS environment (AWS_PROFILE). Results go to
out/, which is not committed.
"""

import io
import json
import pathlib
import subprocess
import sys
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.config import Config

HERE = pathlib.Path(__file__).parent
PLAN = json.loads((HERE / "plan.json").read_text())
FN, ROLE, V2ROLE = "mqbench", "mqbench-lambda", "mqbench-eventbridge-invoke"
KEEP = {"sqs", "sns", "events", "eventbridgev2", "sts"}
UPLOAD = Config(read_timeout=300, connect_timeout=15, retries={"total_max_attempts": 4})
NO_RETRY = Config(retries={"total_max_attempts": 1}, read_timeout=920, connect_timeout=10)


def regions():
    return sorted({e["region"] for e in PLAN})


def account():
    return boto3.client("sts").get_caller_identity()["Account"]


def setup():
    iam, acct = boto3.client("iam"), account()

    def role(name, service, policy):
        trust = {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"Service": service}, "Action": "sts:AssumeRole"}]}
        try:
            iam.create_role(RoleName=name, AssumeRolePolicyDocument=json.dumps(trust))
        except iam.exceptions.EntityAlreadyExistsException:
            pass
        iam.put_role_policy(RoleName=name, PolicyName="mqbench", PolicyDocument=json.dumps(policy))

    role(V2ROLE, "events.amazonaws.com", {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Action": ["sqs:SendMessage", "sqs:GetQueueAttributes"],
        "Resource": f"arn:aws:sqs:*:{acct}:mqbench-*"}]})
    role(ROLE, "lambda.amazonaws.com", {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["sqs:*", "sns:*", "events:*"], "Resource": "*"},
        {"Effect": "Allow", "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
         "Resource": "*"},
        {"Effect": "Allow", "Action": "iam:PassRole", "Resource": f"arn:aws:iam::{acct}:role/{V2ROLE}"}]})
    print("roles ready; waiting 15 s for IAM to propagate")
    time.sleep(15)


def package():
    build = HERE / "build"
    if not (build / "boto3").exists():
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "--target", str(build), "boto3"], check=True)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.write(HERE / "lambda" / "handler.py", "handler.py")
        data = build / "botocore" / "data"
        for f in build.rglob("*"):
            if not f.is_file() or "__pycache__" in f.parts:
                continue
            # keep only the service models the handler uses: the upload shrinks from 19 MB to about 2 MB
            if data in f.parents and f.parent != data and f.relative_to(data).parts[0] not in KEEP:
                continue
            z.write(f, f.relative_to(build).as_posix())
    return buf.getvalue()


def deploy():
    code, acct = package(), account()
    print(f"package: {len(code) / 1e6:.1f} MB")

    def one(region):
        lam = boto3.client("lambda", region_name=region, config=UPLOAD)
        try:
            lam.create_function(FunctionName=FN, Runtime="python3.13", Handler="handler.handler",
                                Role=f"arn:aws:iam::{acct}:role/{ROLE}", Code={"ZipFile": code},
                                Timeout=900, MemorySize=2048)
        except lam.exceptions.ResourceConflictException:
            lam.update_function_code(FunctionName=FN, ZipFile=code)
        lam.get_waiter("function_active_v2").wait(FunctionName=FN)
        lam.get_waiter("function_updated_v2").wait(FunctionName=FN)
        return region

    with ThreadPoolExecutor(3) as ex:
        for r in ex.map(one, regions()):
            print("deployed", r)


def run(labels):
    acct = account()
    todo = [e for e in PLAN if not labels or e["label"] in labels]
    out = HERE / "out"
    out.mkdir(exist_ok=True)

    def one(e):
        lam = boto3.client("lambda", region_name=e["region"], config=NO_RETRY)
        params = dict(e.get("params", {}))
        if e["experiment"] in ("eb_v2", "latency"):
            params["role"] = f"arn:aws:iam::{acct}:role/{V2ROLE}"
        started = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        r = lam.invoke(FunctionName=FN, Payload=json.dumps({"experiment": e["experiment"], "params": params}))
        body = json.loads(r["Payload"].read())
        body.update({"label": e["label"], "region": e["region"], "started_utc": started})
        (out / f"{e['label']}.json").write_text(json.dumps(body, indent=2))
        return body

    # one experiment per Region at a time, Regions in parallel
    by_region = {}
    for e in todo:
        by_region.setdefault(e["region"], []).append(e)

    def chain(items):
        return [one(e) for e in items]

    with ThreadPoolExecutor(len(by_region) or 1) as ex:
        for results in ex.map(chain, by_region.values()):
            for b in results:
                print(f"{b['label']:<28} {b['region']:<15} {b.get('seconds')}s "
                      f"calls={b.get('api_calls')} error={b.get('error')} "
                      f"throttled={b.get('throttled_resends')}")


def sweep():
    for region in regions():
        s = boto3.session.Session(region_name=region)
        sqs, sns, ev, v2 = s.client("sqs"), s.client("sns"), s.client("events"), s.client("eventbridgev2")
        left = []
        for url in sqs.list_queues(QueueNamePrefix="mqbench-").get("QueueUrls", []):
            sqs.delete_queue(QueueUrl=url)
            left.append("queue")
        for t in sns.list_topics().get("Topics", []):
            if ":mqbench-" in t["TopicArn"]:
                sns.delete_topic(TopicArn=t["TopicArn"])
                left.append("topic")
        for b in ev.list_event_buses(NamePrefix="mqbench-").get("EventBuses", []):
            for rule in ev.list_rules(EventBusName=b["Name"]).get("Rules", []):
                ids = [t["Id"] for t in ev.list_targets_by_rule(Rule=rule["Name"], EventBusName=b["Name"])["Targets"]]
                if ids:
                    ev.remove_targets(Rule=rule["Name"], EventBusName=b["Name"], Ids=ids)
                ev.delete_rule(Name=rule["Name"], EventBusName=b["Name"])
            ev.delete_event_bus(Name=b["Name"])
            left.append("classic bus")
        try:
            for b in v2.list_event_buses().get("EventBuses", []):
                arn = b.get("EventBusArn") or b.get("Arn")
                if "/mqbench-" not in arn:
                    continue
                for sub in v2.list_subscribers(EventBusArn=arn).get("Subscribers", []):
                    v2.delete_subscriber(SubscriberArn=sub.get("SubscriberArn") or sub.get("Arn"))
                time.sleep(5)
                v2.delete_event_bus(EventBusArn=arn)
                left.append("new bus")
        except Exception as e:  # Region without the new bus
            left.append(f"new bus check skipped: {type(e).__name__}")
        print(region, "removed:", left or "nothing")


def teardown():
    sweep()
    for region in regions():
        s = boto3.session.Session(region_name=region)
        try:
            s.client("lambda").delete_function(FunctionName=FN)
        except Exception:
            pass
        try:
            s.client("logs").delete_log_group(logGroupName=f"/aws/lambda/{FN}")
        except Exception:
            pass
    iam = boto3.client("iam")
    for name in (ROLE, V2ROLE):
        try:
            iam.delete_role_policy(RoleName=name, PolicyName="mqbench")
            iam.delete_role(RoleName=name)
        except Exception as e:
            print("role", name, type(e).__name__)
    print("functions, log groups and roles removed")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "help"
    if cmd == "run":
        run(sys.argv[2:])
    elif cmd in ("setup", "deploy", "sweep", "teardown"):
        globals()[cmd]()
    else:
        print(__doc__)
