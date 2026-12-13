# Schema Trestle

Schema Trestle rehearses PostgreSQL schema changes while multiple application versions overlap. It starts a new local cluster, loads representative data, applies each migration phase, and runs the version probes against the resulting schema. It reports the first failing phase and the specific probe, assertion, or migration step.

## Run a rehearsal

Install Go 1.27.5 or newer and PostgreSQL 16 or 18. Build the command from the source checkout. Put `initdb` and `postgres` on PATH or pass their directory with `--pg-bin`.

```sh
go build -o schema-trestle .
./schema-trestle run --pg-bin "$(pg_config --bindir)" examples/compatible.json
```

The example transitions a library request queue from legacy state to a canonical stage. During expansion, the legacy writer and bridge writer use separate PostgreSQL backends. The contract phase removes the old column only after the canonical writer takes over. Final assertions check both queue totals.

Try an incompatible plan and inspect the reported phase and SQLSTATE.

```sh
./schema-trestle run --pg-bin "$(pg_config --bindir)" examples/premature-contract.json
./schema-trestle run --pg-bin "$(pg_config --bindir)" --format json examples/incompatible-default.json
```

The premature-contract example reported this result on PostgreSQL 18.7.

```text
failed   early-contract  (2 concurrent PostgreSQL backends)
    legacy/stale-client verify-legacy-state [42703] expected column is absent

First failure: early-contract
```

| Fixture | First failure |
| --- | --- |
| [Required field](examples/required-field.json) | Existing rows have no value for a newly required column |
| [Incompatible default](examples/incompatible-default.json) | The old writer succeeds but its request gets the wrong initial state |
| [Premature contract](examples/premature-contract.json) | The old reader references a removed column while the new writer is active |

`validate` checks the plan format without starting PostgreSQL. Exit code 0 means the selected command passed, 1 means the rehearsal found an incompatibility, and 2 means an invalid request, interrupted run or environment error.

## Author a plan

Use a small synthetic fixture and version-specific SQL probes that represent your application's behavior. Give each phase its migration steps, active clients, and checks for the committed state. The [plan format](docs/format.md) documents allowed SQL, named arguments, scalar expectations, and reports.

Each run creates its own cluster with TCP disabled. The CLI accepts no database URL. Probes execute under an isolated database role and only connect through the generated Unix socket. Migrations run before the overlapping application probes in each phase. The migrations and probes share one isolated role, so the results cover schema and data behavior under that role. See the [design notes](docs/design.md) for isolation and timing limits.

## Build and verify

With Go 1.27.5 or newer:

```sh
go build -o schema-trestle .
TRESTLE_TEST_PG_BIN="$(pg_config --bindir)" go test ./...
```

CI rehearses the compatible and incompatible samples using PostgreSQL 16 on Ubuntu x86-64 and PostgreSQL 18 on Apple Silicon macOS. The integration suite verifies first failure, concurrent backend count, transactional rollback, single-statement execution, and socket isolation with inherited connection settings present.

[Security](SECURITY.md) · [MIT license](LICENSE) · [Third-party licenses](THIRD_PARTY_LICENSES.txt) · [Changelog](CHANGELOG.md)
