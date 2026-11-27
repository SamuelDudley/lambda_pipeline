# NiFi Lambda replacement

One codebase, two Lambdas. Both are deployed from the same build with a different handler.

| Lambda | Handler | Triggers |
|---|---|---|
| Ingest (file moves) | `lambda_function.ingest_handler` | Schedule, and itself |
| Pipeline (everything else) | `lambda_function.lambda_handler` | Raw queue, events queue, raw DLQ, events DLQ, direct NiFi invoke |

## Flow

1. **Ingest:** list the supplier bucket, copy each object to `raw/staging/<yyyy>/<mm>/<dd>/<source key>`, delete the source objects that copied. If it runs out of time it re-invokes itself.
2. **Split (raw queue):** stream the JSON list, write each event to `events/staging/<yyyy>/<mm>/<dd>/<source key>/<n>.jsonl.gz`, then move the raw file to `raw/processed/`.
3. **Events (events queue):** read one event, call `process_event`, move it to `events/processed/`.
4. **DLQs:** move the object a dead message points at to `raw/error/` or `events/error/`.

Files that can never be parsed skip the retries and go straight to the error prefix, with the reason in the `error-reason` object metadata.

## Before deploying

`src/pipeline/legacy.py` is a placeholder. Replace `process_event` and `handle` with the existing MISP code. `process_event` must raise on failure.

## Environment variables

| Lambda | Variable | Default | Purpose |
|---|---|---|---|
| Ingest | `SOURCE_BUCKET` | required | Supplier bucket |
| Ingest | `SOURCE_PREFIX` | empty | Limit the listing to a prefix |
| Ingest | `PIPELINE_BUCKET` | required | Bucket we own |
| Ingest | `INGEST_PROCESSES` | vCPU count | Worker processes; `1` copies in-process |
| Ingest | `INGEST_THREADS` | `32` | Copy threads per process |
| Ingest | `INGEST_MARGIN_MS` | `30000` | Stop starting work this long before timeout |
| Ingest | `INGEST_SELF_INVOKE` | `true` | Re-invoke the function when a run stops at the deadline |
| Pipeline | `RAW_QUEUE_ARN` | required | Routes records to the split step |
| Pipeline | `EVENTS_QUEUE_ARN` | required | Routes records to the events step |
| Pipeline | `RAW_DLQ_ARN` | required | Routes records to the DLQ step |
| Pipeline | `EVENTS_DLQ_ARN` | required | Routes records to the DLQ step |
| Pipeline | `PIPELINE_MARGIN_MS` | `10000` | Stop starting work this long before timeout |

The four queue ARNs must match the `EventSourceArn` of the corresponding trigger exactly. A record from an unrecognised queue is reported as failed.

## Deployment settings (CloudFormation)

These are starting values, not measurements. The ingest worker count and the events concurrency should be revisited after the first real run.

### Ingest Lambda (`AWS::Lambda::Function`)

| Property | Value | Why |
|---|---|---|
| `Handler` | `lambda_function.ingest_handler` | Entrypoint override |
| `Runtime` | `python3.14` | |
| `Architectures` | `[arm64]` | Cheaper; use `x86_64` if a MISP dependency has no arm64 build |
| `MemorySize` | `10240` | Bought for CPU: this is what gives 6 vCPUs, and worker processes scale to the vCPU count |
| `Timeout` | `900` | Runs are deadline-aware and resumable |
| `ReservedConcurrentExecutions` | `1` | Guarantees runs never overlap |
| `RecursiveLoop` | `Allow` | Without it Lambda stops the self-invoke chain after about 16 runs |
| Environment `INGEST_MARGIN_MS` | `60000` | Time for in-flight pages to finish and delete |

Async behaviour (`AWS::Lambda::EventInvokeConfig`):

| Property | Value | Why |
|---|---|---|
| `MaximumEventAgeInSeconds` | `60` | A trigger that cannot start within a minute is dropped; the next tick replaces it |
| `MaximumRetryAttempts` | `0` | A failed run is repeated by the next tick |

Schedule: `rate(1 minute)`.

### Pipeline Lambda (`AWS::Lambda::Function`)

| Property | Value | Why |
|---|---|---|
| `Handler` | `lambda_function.lambda_handler` | Entrypoint override |
| `Runtime` | `python3.14` | |
| `Architectures` | `[arm64]` | As above |
| `MemorySize` | `2048` | Sized for the split step; raise it if `process_event` is CPU-heavy |
| `Timeout` | `300` | Covers a worst-case 250 MB split |
| `ReservedConcurrentExecutions` | `107` or more | At least the sum of the trigger limits below |
| Environment `PIPELINE_MARGIN_MS` | Longer than the slowest single MISP write | The deadline is only checked between records |

### Triggers (`AWS::Lambda::EventSourceMapping`)

All four need `FunctionResponseTypes: [ReportBatchItemFailures]`. **This is load-bearing:** the handler reports failures in its return value and does not raise, so without this setting Lambda deletes failed messages as if they had succeeded.

| Queue | `BatchSize` | `ScalingConfig.MaximumConcurrency` | Notes |
|---|---|---|---|
| Raw | `1` | `100` | One file per invocation |
| Events | `10` | `3` | This is the limit on concurrent MISP writers |
| Raw DLQ | `10` | `2` | |
| Events DLQ | `10` | `2` | |

### Concurrency: trigger limit versus function limit

- **Maximum concurrency** is set on a trigger and caps the copies running for that one queue.
- **Reserved concurrency** is set on the function and caps all copies across every trigger.

The MISP limit of 3 belongs on the events trigger, not on the function. If it were on the function, splitting and MISP writes would share three slots, and a queue that finds every slot busy has its messages sent back. Each of those counts as a receive, so healthy messages would drift to the DLQ. The function limit only needs to be large enough never to get in the way.

### Queues (`AWS::SQS::Queue`)

| Property | Raw and events queues | DLQs | Why |
|---|---|---|---|
| `VisibilityTimeout` | `1800` | `1800` | Six times the function timeout |
| `MessageRetentionPeriod` | `1209600` (14 days) | `1209600` (14 days) | See below |
| `RedrivePolicy.maxReceiveCount` | `5` | n/a | Headroom for deadline hand-backs, which count as receives |

- **Retention:** MISP writes are slow and limited to 3 at a time, so events queue up. SQS deletes a message that outlives the retention period without sending it to the DLQ, which strands its object in `events/staging/`.
- **Retry delay:** a failed message only reappears after the visibility timeout, so each retry waits 30 minutes. To shorten it, lower the function timeout and the visibility timeout together, keeping the six-to-one ratio.

### S3 notifications

On the pipeline bucket, `s3:ObjectCreated:*` to:

- the raw queue, filtered to prefix `raw/staging/`
- the events queue, filtered to prefix `events/staging/`

The prefix filters stop moves into `processed/` and `error/` from triggering anything.

### IAM

Ingest role:

| Action | Resource |
|---|---|
| `s3:ListBucket` | Supplier bucket |
| `s3:GetObject`, `s3:GetObjectTagging`, `s3:DeleteObject` | Supplier bucket objects |
| `s3:PutObject`, `s3:PutObjectTagging` | `raw/staging/*` in the pipeline bucket |
| `lambda:InvokeFunction` | The ingest function itself |

The supplier's bucket policy must grant the same S3 actions to this role, plus KMS access if their objects are encrypted with a customer key.

Pipeline role:

| Action | Resource |
|---|---|
| `s3:ListBucket` | Pipeline bucket |
| `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject` | `raw/*` and `events/*` in the pipeline bucket |
| `sqs:ReceiveMessage`, `sqs:DeleteMessage`, `sqs:GetQueueAttributes` | All four queues |

`s3:ListBucket` is required on both roles, not optional. Without it S3 answers a request for a missing object with access denied, so the code cannot recognise an already-handled object and treats duplicates as failures.

Both roles also need the usual CloudWatch Logs permissions, and the pipeline role needs whatever the MISP code already uses.

### Alarms

- Depth of each DLQ, and age of the oldest message in each DLQ (nothing sits behind them).
- Age of the oldest message on the raw and events queues.
- Errors on both Lambdas.

## Development

```
uv sync
uv run pytest
uv run mypy src tests
uv run ruff check .
```

The flow tests run against moto S3 and SQS with real bucket notifications (prefix-filtered) and redrive policies. moto does not run Lambda triggers, so a small `pump` helper in `tests/conftest.py` stands in for them: it receives from each queue, invokes the handler, and deletes only the messages not reported as failed. The ingest self-invoke is stubbed.

The multi-process ingest test starts a local moto server, because moto's in-process mock is not visible to forked workers.

## Not verified

- Nothing has run on real Lambda, including the worker processes and the self-invoke.
- Ingest throughput against real S3 is unmeasured.
- S3 faults (throttling, access denied, failed deletes) and a worker dying mid-page are handled in code but not exercised by the tests.
