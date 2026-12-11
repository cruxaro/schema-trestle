# Schema Trestle design

Schema Trestle rehearses a rollout plan on a fresh PostgreSQL cluster. A plan defines a small representative dataset, old and new version probes, ordered deployment phases, and compatibility assertions. The runner records the first failed phase and the probes and checks that produced it. Teams can compare plans that stage the transitional schema differently before attempting a deployment.

## Isolation

The runner accepts no target database URL. It uses native PostgreSQL binaries to initialize a private temporary cluster with TCP disabled and a Unix socket inside a mode 0700 directory. Both driver configuration and the socket dialer pin connections to that cluster. Plan SQL executes under the isolated database owner with no cluster administration privileges. Shut the cluster down before removing its own temporary data. Leave the directory with a diagnostic if shutdown fails.

Use bounded, reviewed SQL and synthetic test data. The isolated database protects existing databases. It is not an operating-system sandbox for SQL or PostgreSQL binaries from an untrusted source.

## Phase semantics

Baseline fixture setup and each phase's migration statements execute transactionally. Each phase opens a separate transaction for every named probe, holds them at a start barrier, then runs their read and write steps concurrently. Completed probe transactions commit, and final assertions check the resulting state from a read-only transaction. A phase with a migration, probe, or assertion error stops the plan. Record PostgreSQL SQLSTATE and the responsible step without writing SQL inputs or returned data into reports.

The overlap models two or more app versions on the phase's committed schema. PostgreSQL can schedule their transactions in different orders. Fixtures that require deterministic acceptance should assert postconditions valid across supported interleavings. The report identifies the observed failure and does not certify production availability or lock behavior.

## Acceptance

- An expand, backfill, migrate and contract plan allows both versions to write in the overlap and preserves the expected queue state.
- Adding a required column without a value fails with existing rows. Changing the default to an incompatible value can leave every statement successful while breaking a compatibility assertion. Removing an old column during the overlap fails the old probe.
- Local source and installed binary smoke, exact-version Linux and macOS CI, a connection targeting test, and a deliberate SQL error verify failure behavior and cluster cleanup.

## References

- [PostgreSQL initdb](https://www.postgresql.org/docs/18/app-initdb.html) describes private cluster creation.
- [PostgreSQL socket and listener settings](https://www.postgresql.org/docs/18/runtime-config-connection.html) describe disabling TCP and configuring a private Unix socket.
- [PostgreSQL ALTER TABLE](https://www.postgresql.org/docs/18/sql-altertable.html) describes defaults, validation, and migration locking.
- [Prisma expand and contract guide](https://www.prisma.io/docs/guides/database/data-migration) provides a practical example of staging a data transition separately from removing the old API.
