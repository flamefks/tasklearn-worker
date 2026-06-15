# Background Worker

Standalone Go background worker for consuming asynchronous e-commerce tasks from Redis.

## What is implemented

- Structured task format with `id`, `type`, `payload`, `attempts`, and `created_at`.
- Redis-backed queue with a main queue and dead-letter queue.
- Persistent worker process with configurable parallel consumers.
- Dispatch handlers for:
  - `send_email`
  - `generate_report`
  - `process_image`
- Simulated long-running work with `time.Sleep`.
- JSON logging for task receive/start/end/failure events.
- Basic retry handling: failed tasks are requeued with an incremented `attempts` counter.
- Dead-letter publishing: tasks that exceed `TASK_MAX_ATTEMPTS` are moved to the DLQ.
- Submitter command that enqueues sample tasks of different types.

## Queue lifecycle

| Queue | Purpose | Consumed by the worker |
| --- | --- | --- |
| `tasks` | Main queue for new tasks and retry attempts | Yes |
| `tasks:dlq` | Dead-letter queue for malformed tasks or tasks that exceeded retry attempts | No |

Retry flow:

1. A task is consumed from `tasks`.
2. If the handler succeeds, the task is completed.
3. If the handler fails and `attempts < TASK_MAX_ATTEMPTS`, the worker increments `attempts` and publishes the task back to `tasks`.
4. If the handler fails after the allowed attempts, the worker publishes the task to `tasks:dlq`.

The DLQ is not consumed by the normal worker process. It is intended for manual inspection or a separate recovery/reprocessing tool.

## Configuration

All settings are optional and have local defaults.

| Variable | Default | Description |
| --- | --- | --- |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `REDIS_PASSWORD` | empty | Redis password |
| `REDIS_DB` | `0` | Redis database index |
| `QUEUE_NAME` | `tasks` | Main task queue |
| `QUEUE_DLQ_NAME` | `tasks:dlq` | Dead-letter queue |
| `QUEUE_GET_TIMEOUT` | `5s` | Redis blocking pop timeout |
| `TASK_MAX_ATTEMPTS` | `3` | Maximum handler attempts before DLQ |
| `WORKER_MAX_PARALLEL` | `4` | Number of parallel worker loops |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, or `error` |

## Run locally

Start Redis, then run the worker:

```bash
go run ./cmd/worker
```

In another terminal, submit sample tasks:

```bash
go run ./cmd/submitter
```

Inspect queues with Redis CLI if needed:

```bash
redis-cli LRANGE tasks 0 -1
redis-cli LRANGE tasks:dlq 0 -1
```
