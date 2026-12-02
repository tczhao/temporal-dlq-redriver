# temporal-dlq-redriver

When a Temporal history task keeps failing, the server parks it in the history-task DLQ, and nothing reads it back: the workflow hangs. temporal-dlq-redriver watches the DLQ of a self-hosted Temporal cluster and puts parked work back. Fresh rows are merged, a run that parks again gets one refresh, and old or odd rows are left for a person. It never purges.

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
- Needs only gRPC access to the frontend's AdminService, with a system admin claim. No Kubernetes API access, no stored state. Temporal Cloud is not supported.

Tested against Temporal server v1.30.x on Postgres and Cassandra.

## Install

Helm:

```sh
helm install dlq oci://ghcr.io/tczhao/charts/temporal-dlq-redriver --version 0.1.2 \
  --set address=temporal-frontend.temporal:7233 \
  --set secretName=temporal-dlq-tls --set tls.ca=ca.crt --set tls.cert=tls.crt --set tls.key=tls.key
```

It starts in dry-run. Read its plan in the logs, then `--set mode=auto`. Every chart value: [Deploy](operate.md#deploy).

Container, against a local dev server without TLS:

```sh
docker run --rm ghcr.io/tczhao/temporal-dlq-redriver:v0.1.2 plan --address host.docker.internal:7233 --insecure
```

Binary: download `temporal-dlq-redriver-<os>-<arch>` from [Releases](https://github.com/tczhao/temporal-dlq-redriver/releases) and check it against `checksums.txt`. Or, with Go 1.26.11 or later:

```sh
go install github.com/tczhao/temporal-dlq-redriver/cmd/temporal-dlq-redriver@v0.1.2
```

## Use

| Command | What it does |
|---|---|
| `plan --address HOST:PORT` | One read-only pass: each queue, and what auto mode would do |
| `run --address HOST:PORT --mode auto` | The loop. Without `--mode auto` it only plans |
| `drain --address HOST:PORT --category 1 --through ID --write` | Clears a backlog by hand. Without `--write` it prints the plan. Categories: 1 transfer, 2 timer, 4 visibility |

A first `plan` on a cluster with a fresh transfer backlog and an old timer backlog looks like this (fields trimmed):

```
{"level":"INFO","msg":"queue","task_category":"transfer","in_scope":true,"rows":120,"age":"2h10m0s"}
{"level":"INFO","msg":"queue","task_category":"timer","in_scope":true,"rows":98,"age":"1650h0m0s"}
{"level":"INFO","msg":"hold","task_category":"transfer","reason":"quiet"}
{"level":"WARN","msg":"escalation","task_category":"timer","reason":"old","rows":98}
```

The transfer rows wait for the quiet window, then `run --mode auto` merges them; the timer rows are past the 6 h cutoff and left for a person.

## Where to go next

| I want to | Read |
|---|---|
| Connect it securely | [Connection](operate.md#connection) |
| See every flag and its default | [Configuration](operate.md#configuration) |
| Know which databases work | [Persistence backends](operate.md#persistence-backends) |
| Monitor it | [Telemetry](operate.md#telemetry) and [Example alerts](operate.md#example-alerts) |
| Clear a backlog by hand | [Drain a backlog](operate.md#drain-a-backlog) |
| Act on an alert | [Handle an escalation](operate.md#handle-an-escalation), [A long hold](operate.md#a-long-hold), [Lane down](operate.md#lane-down) |
| Purge rows | [Purge via tdbg](operate.md#purge-via-tdbg): the redriver never purges |
| Understand the design | [The plan](plan.md), then [one tick](flow.md) |

Source, issues and releases are on [GitHub](https://github.com/tczhao/temporal-dlq-redriver). [Contributing](https://github.com/tczhao/temporal-dlq-redriver/blob/main/CONTRIBUTING.md) · [Security](https://github.com/tczhao/temporal-dlq-redriver/blob/main/SECURITY.md) · [MIT License](https://github.com/tczhao/temporal-dlq-redriver/blob/main/LICENSE)
