# temporal-dlq-redriver

Redrives Temporal history tasks parked in the history-task DLQ of a self-hosted Temporal cluster. Fresh parks are merged back automatically, a run that parks again gets one refresh, and anything old or odd is handed to a person. It never purges.

Status: under construction. The design is in [PLAN.md](PLAN.md) and [docs/](docs/).

Licensed under the [Apache License 2.0](LICENSE).
