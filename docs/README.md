# Docs

## Using the redriver

| I want to | Read |
|---|---|
| Install it | [README](../README.md#install), then [Deploy](operate.md#deploy) for every chart value |
| Connect it securely | [Connection](operate.md#connection) |
| See every flag and its default | [Configuration](operate.md#configuration) |
| Know which databases work | [Persistence backends](operate.md#persistence-backends) |
| Monitor it | [Telemetry](operate.md#telemetry) and [Example alerts](operate.md#example-alerts) |
| Clear a backlog by hand | [Drain a backlog](operate.md#drain-a-backlog) |
| Act on an alert | [Handle an escalation](operate.md#handle-an-escalation), [A long hold](operate.md#a-long-hold), [Lane down](operate.md#lane-down) |
| Purge rows | [Purge via tdbg](operate.md#purge-via-tdbg): the redriver never purges |

## How it works

| Topic | Read |
|---|---|
| The whole design on one page | [PLAN.md](../PLAN.md) |
| One tick, state, invariants, failure modes | [flow.md](flow.md) |
| How it reads the DLQ | [inspect.md](inspect.md) |
| How it decides: the walk, guards, repeats | [policy.md](policy.md) |
| How it acts: merge, refresh, drain | [execute.md](execute.md) |
| Diagrams of each decision | [diagrams.md](diagrams.md) |
| The e2e suite and release | [e2e](operate.md#e2e), [Release](operate.md#release) |
| Design reviews and what they changed | [review.md](review.md) |
