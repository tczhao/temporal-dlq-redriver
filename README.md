# temporal-dlq-redriver

**For people who run their own Temporal server.** Not for Temporal Cloud, which doesn't expose the API this needs.

When a Temporal history task keeps failing, the server parks it in the history-task DLQ, and nothing reads it back. If that task was a workflow's next step or timer, the workflow hangs, even after the cluster recovers. temporal-dlq-redriver watches that DLQ and puts parked work back. Fresh rows are merged, a run that parks again gets one refresh, and old or odd rows are left for a person. It never purges.

Reports from people running their own clusters:

- [17,801 parked tasks](https://community.temporal.io/t/safe-way-to-clean-up-32m-orphan-visibility-rows-left-by-9784-1-25-2-mysql/19811/7), found about a year after the last one parked, with 4,114 workflows still showing as running.
- [Tasks parked during a PostgreSQL outage](https://github.com/temporalio/temporal/issues/12962) stay parked until an operator recovers them. Closed as expected behaviour.
- [One parked timer](https://github.com/temporalio/temporal/issues/11402) kept a task queue from running activities for 44 hours. Reported by this project's author.

A Temporal engineer's [runbook](https://github.com/tsurdilo/temporal-server-operations/blob/HEAD/observability/alerts/server/runbooks/80-history-task-dlq-stranding.md) for this is to fix the cause, then redrive the DLQ by hand. The redriver does the second part.

## See it work

With Docker, and ports 7233 and 8474 free:

```sh
git clone https://github.com/tczhao/temporal-dlq-redriver && cd temporal-dlq-redriver
./examples/demo/run.sh
```

It starts a throwaway Temporal cluster, takes the matching service down while a workflow starts, and brings it back. The cluster is healthy again, but the workflow stays `RUNNING` with its first task parked. Then the redriver starts, and the workflow completes (log trimmed):

```
15 seconds later the cluster is healthy and the worker is polling, but order-42 is RUNNING.
{"msg":"connected","mode":"auto","server_version":"1.33.0"}
{"msg":"queue","task_category":"transfer","in_scope":true,"rows":1,"age":"23s"}
{"msg":"action","mode":"auto","action":"merge","task_category":"transfer","rows":1,"result":"ok"}
order-42 is COMPLETED: the worker got the task the DLQ was holding.
```

It takes about 2 minutes once the images are pulled and built, about 6 the first time, and removes everything it started.

## Why not just tdbg?

`tdbg dlq` can list, read, merge and purge the same queues, and the redriver leaves the hard cases to it. What it adds is the watching and the judgement:

| | `tdbg dlq merge` | temporal-dlq-redriver |
|---|---|---|
| Runs | When a person notices and runs it | Every 30 s |
| Merges | Every row up to a message ID | Rows from the front, up to the first one that is old, unreadable or failing again |
| While the cluster is unhealthy | Starts anyway | Waits until it has been healthy for 10 minutes, and cancels its own job if history turns unhealthy |
| A task that parks again | Merge it again | One refresh, then it goes to a person |
| Tells you | What you ask it | Metrics, logs and example alerts |

You can also make parking rarer: raise `history.TaskDLQUnexpectedErrorAttempts` (default 70, about 76 minutes of failures), or turn the DLQ off with `history.TaskDLQEnabled`. Raising it helps with longer outages, and the redriver still catches what parks. With the DLQ off, nothing parks, but a task that fails with a terminal error is dropped for good, and one that can never succeed is retried forever.

## How it works

```mermaid
flowchart LR
  subgraph T["Self-hosted Temporal cluster"]
    H["History"] -- "task keeps failing" --> Q[("History-task DLQ")]
    F["Frontend AdminService"]
  end
  R["temporal-dlq-redriver<br/>one per cluster, every 30 s"]
  F -- "read the DLQ and cluster health" --> R
  R -- "merge rows back, refresh a stuck run" --> F
  F --> H
  R -- "/metrics" --> P["Prometheus"]
  P -- "old, odd or repeating rows" --> O["Operator: drain or tdbg"]
```

- Acts only once history, matching and the worker service have been healthy, and the queue quiet, for 10 minutes.
- Merges in jobs of at most 500 rows, one job at a time.
- Escalates rows older than 6 h, rows it can't decode, and runs that keep failing.
- Needs only gRPC access to the frontend's AdminService, with a system admin claim. No Kubernetes API access, no stored state.
- Leans on Temporal itself: a merge runs as the server's own workflow, `temporal-sys-dlq-workflow`, with one fixed workflow ID per queue. That ID is the lock, so the redriver and a person with `tdbg` can't run two jobs on one queue, and a query on that workflow reports progress. A run that parks again is refreshed, which rebuilds its tasks from the workflow's state.

Tested against Temporal server v1.30.x, v1.31.x, v1.32.x and v1.33.x on Postgres and Cassandra.

## Install

Helm, from the chart in this repo's registry:

```sh
helm install dlq oci://ghcr.io/tczhao/charts/temporal-dlq-redriver \
  --set address=temporal-frontend.temporal:7233 \
  --set secretName=temporal-dlq-tls --set tls.ca=ca.crt --set tls.cert=tls.crt --set tls.key=tls.key
```

It starts in dry-run. Read its plan in the logs, then `--set mode=auto`. Without `--version` this installs the newest release; in production pin one from [Releases](../../releases), which also says what to do when upgrading.

Container, against a local dev server without TLS, with Docker Desktop:

```sh
docker run --rm ghcr.io/tczhao/temporal-dlq-redriver:v0.4.2 plan --address host.docker.internal:7233 --insecure
```

On Linux, where the dev server listens only on localhost, share the host's network:

```sh
docker run --rm --network host ghcr.io/tczhao/temporal-dlq-redriver:v0.4.2 plan --address localhost:7233 --insecure
```

Binary: download `temporal-dlq-redriver-<os>-<arch>` from [Releases](../../releases) and check it against `checksums.txt`.

Go 1.26.12 or later:

```sh
go install github.com/tczhao/temporal-dlq-redriver/cmd/temporal-dlq-redriver@latest
```

## Use

| Command | What it does |
|---|---|
| `plan --address HOST:PORT` | One read-only pass: each queue, and what auto mode would do |
| `run --address HOST:PORT --mode auto` | The loop. Without `--mode auto` it only plans |
| `drain --address HOST:PORT --category 1 --through ID --write` | Clears a backlog by hand. Without `--write` it prints the plan. Categories: 1 transfer, 2 timer, 4 visibility |

Output is JSON lines. On a healthy cluster `plan` says `the DLQ is empty`. With a fresh transfer backlog and an old timer backlog it looks like this (fields trimmed):

```
{"level":"INFO","msg":"connected","mode":"dry-run","server_version":"1.32.3"}
{"level":"INFO","msg":"queue","task_category":"transfer","in_scope":true,"rows":120,"age":"2h10m0s"}
{"level":"INFO","msg":"queue","task_category":"timer","in_scope":true,"rows":98,"age":"1650h0m0s"}
{"level":"WARN","msg":"escalation","task_category":"timer","reason":"old","rows":98,"front_id":1,"age":"1650h0m0s"}
{"level":"INFO","msg":"hold","task_category":"transfer","reason":"quiet"}
{"level":"INFO","msg":"hold","task_category":"transfer","reason":"startup"}
```

The transfer rows wait for the quiet window, and a fresh process waits one out too (`startup`); then `run --mode auto` merges them. The timer rows are past the 6 h cutoff and left for a person.

TLS is verified by default (`--tls-ca`, `--tls-cert`, `--tls-key`, `--token-file`); `--insecure` allows plaintext. Metrics are on `:9090/metrics`, with example alert rules in [deploy/alerts](deploy/alerts). Every flag, runbook and design decision: [docs/](docs/README.md).

Contributing: [CONTRIBUTING.md](CONTRIBUTING.md). Security: [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
