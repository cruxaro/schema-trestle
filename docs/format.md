# Plans and reports

A plan is a UTF-8 JSON file up to 256 KiB. The top-level object contains integer `version` (1), `title`, `setup`, `applications`, and `phases`. Identifiers use up to 48 lowercase ASCII letters, digits, underscores, or hyphens and begin with a letter or digit.

`setup` contains fixture steps. `applications` maps application version IDs to named probes, each of which is an ordered array of steps. `phases` is an array of up to 32 phase objects with these fields.

| Field | Purpose |
| --- | --- |
| `id` | Unique phase identifier |
| `migration` | Up to 32 ordered setup or migration steps |
| `clients` | Up to eight concurrent transactions. Each supplies `id`, `version`, `probe`, and an `arguments` object. |
| `assertions` | Up to 16 read-only scalar checks after the probes commit |

Each step has an `id` and a single PostgreSQL `sql` statement of up to 4 KiB. The optional `expect` turns it into an exact scalar check and is required for assertions. Supported scalars are booleans, signed 64-bit integers, null, and text up to 1 KiB. A query must return exactly one row and one column. Use an explicit cast for numbers other than the supported integer type.

A probe step's `params` names client arguments in SQL placeholder order. For example:

```json
{
  "id": "check-state",
  "sql": "SELECT state FROM requests WHERE request_key = $1::text",
  "params": ["request"],
  "expect": "queued"
}
```

The corresponding client supplies `"arguments": {"request": "example-123"}`. Values are sent separately from SQL. Reuse arguments across steps by repeating their names in the respective arrays.

Setup and migration steps support CREATE, ALTER and DROP for tables, views, and indexes, plus ordinary INSERT, UPDATE, DELETE, SELECT and WITH statements subject to PostgreSQL privileges. Probes support the data and query statements. Assertions use SELECT or WITH in a read-only transaction. Run migration statements that require transaction boundaries as separate rollout phases or use a different rehearsal method for SQL that PostgreSQL prohibits inside a transaction.

## Execution and evidence

Setup and each phase's migration are atomic. Probe transactions start from distinct open connections and run concurrently. A probe that fails rolls back. A successful peer may commit in the disposable cluster before the phase fails. Checks run only once migrations and all probe transactions have succeeded. Later phases remain pending when the rehearsal stops.

JSON reports list the first failure, phase and client results, and SQLSTATE when PostgreSQL supplied one. They omit SQL, argument values, and result values. Whole-run execution is capped at 90 seconds after startup, with a 2-second statement timeout, a 750-millisecond lock timeout, and a 4-second idle transaction timeout. A periodic file-size check stops a rehearsal if the owned cluster grows beyond 256 MiB. These controls are independent of production telemetry and load.
