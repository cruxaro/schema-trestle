# Security boundaries

Use reviewed SQL and small synthetic fixtures. Schema Trestle runs PostgreSQL as the operator's OS user but executes plan SQL under an isolated PostgreSQL role without cluster administration. Native PostgreSQL binaries must come from a trusted installation.

The launcher creates a new temporary directory, disables TCP, and pins the client to a Unix socket inside that directory. It accepts neither an existing data directory nor a connection URI. If PostgreSQL cannot stop, the launcher reports and retains the temporary directory for recovery. PostgreSQL runs with its output streams discarded. The CLI reports SQLSTATE and step IDs without SQL, argument values, or returned data.

The rehearsal limits file size, client count, runtime, and measured test cluster size. The database boundary is for rehearsing owned changes on a disposable instance. It is not an operating-system sandbox for hostile SQL or PostgreSQL binaries.

Report suspected security issues through GitHub's private vulnerability reporting when available. Include synthetic details only.
