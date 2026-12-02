# Contributing

Issues and pull requests are welcome. For anything bigger than a fix, open an issue first.

## Build and test

```sh
go test ./...          # unit tests; Go version from go.mod
go vet ./...
gofmt -l .             # must print nothing
```

End-to-end tests run a real Temporal server in Docker Compose:

```sh
cd test/e2e
docker compose up -d                       # Postgres; add compose.cassandra.yaml to COMPOSE_FILE for Cassandra
go test -tags e2e -count=1 -timeout 50m .
docker compose down -v
```

CI runs the unit tests and the chart checks on every pull request, and the e2e suite on both databases nightly and before each release.

## How changes are made

- Test first: a failing test that shows the behaviour, then the change.
- Keep pull requests small and focused.
- Design changes start from [docs/plan.md](docs/plan.md) and [docs/](docs/). Record a new decision in the doc's Decisions section: the options, the choice, its cost, and what would change it.
- The redriver never purges. Pull requests that add purging won't be accepted.

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
