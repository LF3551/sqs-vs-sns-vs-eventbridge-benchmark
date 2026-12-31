# sqs-vs-sns-vs-eventbridge-benchmark

Scripts behind the article
[SQS vs SNS vs EventBridge: One 1 MiB Message Is Billed as 16 Requests](https://www.alekseialeinikov.com/en/blog/topics/cloud/sqs-vs-sns-vs-eventbridge-cost-per-million-messages).

| Part | What it does | Touches AWS |
| --- | --- | --- |
| `mqcost.py` | Prices one million messages of any size on SQS, SNS and both EventBridge buses; break-even against Kinesis and MSK Serverless | no |
| `run.py` + `lambda/handler.py` | Runs the experiments in `plan.json` from a Lambda function inside each Region and counts every API call | creates and deletes a small lab |
| `predict.py` | Turns the run's call counts into the billed units the price pages predict | no |
| `bill.py` | Prints what Cost Explorer billed for one day, by usage type | read-only, $0.01 per call |

## Price a message

```bash
python3 mqcost.py --size 200000
```

```text
One million messages of 200,000 bytes, batch size 1, one consumer reading from SQS
  $    3.60  SQS standard
  $    4.50  SQS FIFO
  $    5.60  SNS to one SQS queue
  $    7.60  EventBridge classic bus to SQS
  $   46.64  EventBridge bus (per GB) to SQS
```

`python3 mqcost.py` prints the table from 1 KiB to 1 MiB, `--publish` shows the producer side only, `--s3` compares the body inline with the body in S3,
`--batch 10` prices batched calls, and `--breakeven` compares a month of SQS with Kinesis on-demand
and MSK Serverless.

The calculator follows what the bill of the run showed: a receive is charged by the 64 KiB chunks of
what it returns, a queue pays one SQS request for every delivery from SNS or EventBridge, a batch is
chunked as one payload on SQS and SNS, and the per-GB bus rounds every event up to 1,024 bytes and
counts binary gigabytes.
Prices are us-east-1 list prices in `prices.json`, with the source of every number.

## Run the experiments

```bash
git clone https://github.com/LF3551/sqs-vs-sns-vs-eventbridge-benchmark
cd sqs-vs-sns-vs-eventbridge-benchmark
python3 -m venv .venv
.venv/bin/pip install boto3
export AWS_PROFILE=your-profile AWS_DEFAULT_REGION=us-east-1

.venv/bin/python run.py setup      # two IAM roles
.venv/bin/python run.py deploy     # one Lambda function per Region in plan.json
.venv/bin/python run.py run        # 26 experiments, about four minutes
.venv/bin/python run.py teardown   # removes functions, log groups, roles and leftovers
.venv/bin/python predict.py        # billed units the price pages predict
.venv/bin/python bill.py 2026-12-30   # what Cost Explorer billed, a day later
```

If your profile signs in with `aws login`, also run `.venv/bin/pip install "botocore[crt]"`.

### Why thirteen Regions

A bill has one line per service, usage type, Region and day. Each question in `plan.json`
(is a receive billed by size, how is a batch chunked, does the queue pay for an SNS delivery)
runs in a Region of its own, so its line on the bill contains nothing else. Use an account with
no other SQS, SNS or EventBridge traffic in those Regions, and skip any Region you already use.

### What a run costs

The plan sends about 400,000 messages. SQS and SNS stay inside their monthly free tier of one
million requests each. The classic EventBridge bus bills about 70,000 events ($0.07) and the
per-GB bus about 1.8 GB ($0.35). Lambda stays inside its free tier.

### How the load is generated

`lambda/handler.py` runs next to the services it measures. SDK retries are off and a hook counts
every HTTP request, so `api_calls` in each result is exact. Throttled calls are sent again and
counted separately. Every experiment creates its own queue, topic or bus with the prefix
`mqbench-` and deletes it before it returns.

The latency experiment builds five routes into five SQS queues and sends 600 messages of 1 KiB
down each one, five per second. `enqueue_ms` is the `SentTimestamp` of the target queue minus the
moment the producer called the API; `end_to_end_ms` ends when a long-polling consumer in the same
function has the message.

## Notes

- Sizes are binary: 64 KiB is 65,536 bytes. AWS pricing pages write "64 KB" for the same chunk.
- The per-GB EventBridge bus uses the `eventbridgev2` client; it is not available in every Region.
- Results are written to `out/`, which is not committed. Check them for your account id before you share them.
- MIT licence. If you use the method or the numbers, please cite the article (`CITATION.cff`).
