package main

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func startTestCluster(t *testing.T) *Cluster {
	t.Helper()
	bin := os.Getenv("TRESTLE_TEST_PG_BIN")
	if _, err := resolveBinaries(bin); err != nil && bin == "" {
		t.Skip("native PostgreSQL binaries unavailable")
	}
	cluster, err := newCluster(context.Background(), bin)
	if err != nil {
		t.Fatalf("start test PostgreSQL: %v", err)
	}
	t.Cleanup(func() {
		if err := cluster.close(); err != nil {
			t.Errorf("stop PostgreSQL: %v", err)
		}
		if _, err := os.Stat(cluster.root); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("owned temporary cluster remains on disk: %v", err)
		}
	})
	return cluster
}

func TestKnownRollouts(t *testing.T) {
	for _, check := range []struct {
		file, first, stepID, state string
	}{
		{"compatible.json", "", "", ""},
		{"required-field.json", "premature-requirement", "require-stage-too-soon", "23502"},
		{"incompatible-default.json", "changed-default", "verify-legacy-state", ""},
		{"premature-contract.json", "early-contract", "verify-legacy-state", "42703"},
	} {
		t.Run(check.file, func(t *testing.T) {
			cluster := startTestCluster(t)
			plan, err := loadPlan(filepath.Join("examples", check.file))
			if err != nil {
				t.Fatal(err)
			}
			report, err := runPlan(context.Background(), cluster, plan)
			if err != nil {
				t.Fatal(err)
			}
			if report.FirstFailure != check.first {
				t.Fatalf("got first failure %q, want %q", report.FirstFailure, check.first)
			}
			if check.first == "" {
				if report.Status != "passed" || report.Phases[1].ConcurrentBackends != 2 {
					t.Fatalf("compatible rollout did not verify both backends: %+v", report.Phases)
				}
				return
			}
			if report.Status != "failed" {
				t.Fatalf("incompatible rollout status %s", report.Status)
			}
			foundStep, afterFailure := false, false
			for _, phase := range report.Phases {
				if afterFailure && phase.Status != "pending" {
					t.Fatalf("executed %s after first failure", phase.ID)
				}
				if phase.ID != check.first {
					continue
				}
				afterFailure = true
				if phase.Status != "failed" {
					t.Fatalf("phase %s was not failed", phase.ID)
				}
				steps := append([]StepReport{}, phase.Migration...)
				for _, client := range phase.Clients {
					steps = append(steps, client.Steps...)
				}
				for _, step := range steps {
					if step.ID == check.stepID && step.Status == "failed" && step.SQLState == check.state {
						foundStep = true
					}
				}
			}
			if !foundStep {
				t.Fatalf("failure step %s/%s absent from %+v", check.stepID, check.state, report.Phases)
			}
		})
	}
}

func TestIsolatedRoleAndAtomicMigration(t *testing.T) {
	t.Setenv("PGHOST", "elsewhere.invalid")
	t.Setenv("PGPORT", "12345")
	t.Setenv("PGDATABASE", "other_db")
	t.Setenv("PGUSER", "outside")
	t.Setenv("PGPASSWORD", "unused-test-value")
	t.Setenv("PGSERVICE", "missing-service")
	t.Setenv("PGSERVICEFILE", "/dev/null")
	t.Setenv("PGOPTIONS", "-c statement_timeout=1")
	cluster := startTestCluster(t)
	ctx := context.Background()

	conn, err := cluster.connect(ctx, planDatabase, planUser)
	if err != nil {
		t.Fatal(err)
	}
	defer closeConnection(conn)
	var database, user string
	var superuser bool
	var socketOnly bool
	err = conn.QueryRow(ctx, "SELECT current_database(), current_user, rolsuper, inet_server_addr() IS NULL FROM pg_roles WHERE rolname=current_user").
		Scan(&database, &user, &superuser, &socketOnly)
	if err != nil || database != planDatabase || user != planUser || superuser || !socketOnly {
		t.Fatalf("unexpected PostgreSQL isolation details: %s %s %t %t %v", database, user, superuser, socketOnly, err)
	}
	if _, err := conn.Exec(ctx, "CREATE TABLE sample (key text NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, "INSERT INTO sample VALUES ('one')"); err != nil {
		t.Fatal(err)
	}
	steps := []SQLStep{
		{ID: "add-first", SQL: "ALTER TABLE sample ADD COLUMN first text"},
		{ID: "fail-second", SQL: "ALTER TABLE sample ADD COLUMN second text NOT NULL"},
	}
	outcomes, passed := executeTransaction(ctx, cluster, steps, false)
	if passed || len(outcomes) != 2 || outcomes[1].SQLState != "23502" {
		t.Fatalf("non-atomic migration outcome: %+v", outcomes)
	}
	assertAbsent := func(name string) {
		t.Helper()
		var exists bool
		err := conn.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_name='sample' AND column_name=$1::text)", name).Scan(&exists)
		if err != nil || exists {
			t.Fatalf("unexpected column %s: exists=%t err=%v", name, exists, err)
		}
	}
	assertAbsent("first")
	outcomes, passed = executeTransaction(ctx, cluster, []SQLStep{
		{ID: "combined", SQL: "ALTER TABLE sample ADD COLUMN combined text; SELECT 1"},
	}, false)
	if passed || len(outcomes) != 1 || outcomes[0].SQLState != "42601" {
		t.Fatalf("multi-statement input was not rejected: %+v", outcomes)
	}
	assertAbsent("combined")
}

func TestPlanValidationRejectsConnectionSettings(t *testing.T) {
	input := filepath.Join(t.TempDir(), "plan.json")
	if err := os.WriteFile(input, []byte(`{"version":1,"database_url":"postgres://unused.invalid"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadPlan(input); err == nil {
		t.Fatal("accepted a connection setting")
	}
}

func TestTransportErrorsAreNotCompatibilityFailures(t *testing.T) {
	for _, err := range []error{
		context.Canceled,
		&net.OpError{Op: "read", Net: "unix", Err: io.EOF},
		&pgconn.PgError{Code: "57P01", Message: "server is shutting down"},
		&pgconn.PgError{Code: "08006", Message: "connection failure"},
	} {
		if report := failed("probe", err); report.Status != "error" {
			t.Errorf("reported infrastructure failure as %s: %v", report.Status, err)
		}
	}
	if report := failed("probe", &pgconn.PgError{Code: "23502"}); report.Status != "failed" {
		t.Errorf("constraint failure reported as %s", report.Status)
	}
}

func TestFinalLimitChecksDiskAndCancellation(t *testing.T) {
	cluster := &Cluster{root: t.TempDir()}
	if err := cluster.executionLimit(context.Background()); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cluster.root, "sparse-test-relation")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(path, clusterByteLimit+1); err != nil {
		t.Fatal(err)
	}
	if err := cluster.executionLimit(context.Background()); err == nil {
		t.Fatal("accepted an over-budget cluster between periodic measurements")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := cluster.executionLimit(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("final limit returned %v instead of cancellation", err)
	}
}
