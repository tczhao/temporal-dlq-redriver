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

Tested against Temporal server v1.30.x, v1.31.x and v1.32.x on Postgres and Cassandra.

## Install

Helm, from the chart in this repo's registry:

```sh
helm install dlq oci://ghcr.io/tczhao/charts/temporal-dlq-redriver \
  --set address=temporal-frontend.temporal:7233 \
  --set secretName=temporal-dlq-tls --set tls.ca=ca.crt --set tls.cert=tls.crt --set tls.key=tls.key
```

It starts in dry-run. Read its plan in the logs, then `--set mode=auto`. Without `--version` this installs the newest release; in production pin one from [Releases](../../releases), which also says what to do when upgrading.

Container, against a local dev server without TLS:

```sh
docker run --rm ghcr.io/tczhao/temporal-dlq-redriver:v0.2.0 plan --address host.docker.internal:7233 --insecure
```

Binary: download `temporal-dlq-redriver-<os>-<arch>` from [Releases](../../releases) and check it against `checksums.txt`.

Go 1.26.11 or later:

```sh
go install github.com/tczhao/temporal-dlq-redriver/cmd/temporal-dlq-redriver@latest
```

## Use

| Command | What it does |
|---|---|
| `plan --address HOST:PORT` | One read-only pass: each queue, and what auto mode would do |
| `run --address HOST:PORT --mode auto` | The loop. Without `--mode auto` it only plans |
| `drain --address HOST:PORT --category 1 --through ID --write` | Clears a backlog by hand. Without `--write` it prints the plan. Categories: 1 transfer, 2 timer, 4 visibility |

Output is JSON lines. A first `plan` on a cluster with a fresh transfer backlog and an old timer backlog looks like this (fields trimmed):

```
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
