package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type Report struct {
	Version      int           `json:"version"`
	Title        string        `json:"title"`
	PostgreSQL   string        `json:"postgresql,omitempty"`
	Status       string        `json:"status"`
	FirstFailure string        `json:"first_failure,omitempty"`
	Setup        []StepReport  `json:"setup,omitempty"`
	Phases       []PhaseReport `json:"phases"`
}

type PhaseReport struct {
	ID                 string         `json:"id"`
	Status             string         `json:"status"`
	Migration          []StepReport   `json:"migration,omitempty"`
	ConcurrentBackends int            `json:"concurrent_backends,omitempty"`
	Clients            []ClientReport `json:"clients,omitempty"`
	Assertions         []StepReport   `json:"assertions,omitempty"`
}

type ClientReport struct {
	ID      string       `json:"id"`
	Version string       `json:"version"`
	Probe   string       `json:"probe"`
	Status  string       `json:"status"`
	Steps   []StepReport `json:"steps,omitempty"`
}

type StepReport struct {
	ID       string `json:"id"`
	Status   string `json:"status"`
	SQLState string `json:"sqlstate,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

var databaseReasons = map[string]string{
	"42601": "PostgreSQL rejected the SQL syntax",
	"42703": "expected column is absent",
	"42P01": "expected relation is absent",
	"42804": "column and value types disagree",
	"23502": "a required field is missing",
	"23503": "a foreign key constraint failed",
	"23505": "a unique constraint failed",
	"23514": "a check constraint failed",
	"22P02": "the value is incompatible with the column type",
	"25006": "write attempted in a read-only assertion",
	"55P03": "lock acquisition timed out or was refused",
	"57014": "statement was canceled or timed out",
	"40P01": "concurrent transactions deadlocked",
	"40001": "transaction could not be serialized",
}

func failed(id string, err error) StepReport {
	report := StepReport{ID: id, Status: "failed", Reason: "database operation failed"}
	var server *pgconn.PgError
	if errors.As(err, &server) {
		report.SQLState = server.Code
		if strings.HasPrefix(server.Code, "08") || server.Code == "57P01" || server.Code == "57P02" || server.Code == "57P03" {
			report.Status, report.Reason = "error", "private PostgreSQL connection was interrupted"
		} else if reason := databaseReasons[server.Code]; reason != "" {
			report.Reason = reason
		}
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		report.Status, report.Reason = "error", "operation canceled or timed out"
	} else {
		var transport net.Error
		if errors.As(err, &transport) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) {
			report.Status, report.Reason = "error", "private PostgreSQL transport failed"
		}
	}
	return report
}

func infrastructureStep(id, reason string) StepReport {
	return StepReport{ID: id, Status: "error", Reason: reason}
}

func resultStatus(steps []StepReport) string {
	for _, step := range steps {
		if step.Status != "passed" {
			return step.Status
		}
	}
	return "passed"
}

func rollback(tx pgx.Tx) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = tx.Rollback(ctx)
}

func scalarValue(result any) (any, bool) {
	switch value := result.(type) {
	case nil:
		return nil, true
	case bool:
		return value, true
	case string:
		return value, len(value) <= 1024
	case int16:
		return int64(value), true
	case int32:
		return int64(value), true
	case int64:
		return value, true
	default:
		return nil, false
	}
}

func executeStep(ctx context.Context, tx pgx.Tx, step SQLStep, arguments Client) StepReport {
	params := make([]any, 0, len(step.Params))
	for _, key := range step.Params {
		value, err := readScalar(arguments.Arguments[key])
		if err != nil {
			return StepReport{ID: step.ID, Status: "failed", Reason: "invalid plan parameter"}
		}
		params = append(params, value)
	}
	passed := StepReport{ID: step.ID, Status: "passed"}
	// Query uses the extended protocol even for a step without parameters.
	// PostgreSQL then rejects more than one statement before executing any.
	rows, err := tx.Query(ctx, step.SQL, params...)
	if err != nil {
		return failed(step.ID, err)
	}
	defer rows.Close()
	if len(step.Expect) == 0 {
		rows.Close()
		if err := rows.Err(); err != nil {
			return failed(step.ID, err)
		}
		return passed
	}
	expected, err := readScalar(step.Expect)
	if err != nil {
		return StepReport{ID: step.ID, Status: "failed", Reason: "invalid plan expectation"}
	}
	actual, err := pgx.CollectExactlyOneRow(rows, func(row pgx.CollectableRow) (any, error) {
		values, err := row.Values()
		if err != nil {
			return nil, err
		}
		if len(values) != 1 {
			return nil, errShape
		}
		value, ok := scalarValue(values[0])
		if !ok {
			return nil, errShape
		}
		return value, nil
	})
	if errors.Is(err, errShape) || errors.Is(err, pgx.ErrNoRows) || errors.Is(err, pgx.ErrTooManyRows) {
		return StepReport{ID: step.ID, Status: "failed", Reason: "expected exactly one supported scalar result"}
	}
	if err != nil {
		return failed(step.ID, err)
	}
	if actual != expected {
		return StepReport{ID: step.ID, Status: "failed", Reason: "returned scalar differs from the plan expectation"}
	}
	return passed
}

var errShape = errors.New("unexpected result shape")

func runSteps(ctx context.Context, tx pgx.Tx, steps []SQLStep, client Client) ([]StepReport, bool) {
	results := make([]StepReport, 0, len(steps))
	for _, step := range steps {
		result := executeStep(ctx, tx, step, client)
		results = append(results, result)
		if result.Status != "passed" {
			return results, false
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return append(results, failed("commit", err)), false
	}
	return results, true
}

func executeTransaction(ctx context.Context, cluster *Cluster, steps []SQLStep, readOnly bool) ([]StepReport, bool) {
	if len(steps) == 0 {
		return nil, true
	}
	conn, err := cluster.connect(ctx, planDatabase, planUser)
	if err != nil {
		return []StepReport{infrastructureStep("connect", "could not open a private PostgreSQL connection")}, false
	}
	defer closeConnection(conn)

	options := pgx.TxOptions{}
	if readOnly {
		options.AccessMode = pgx.ReadOnly
	}
	tx, err := conn.BeginTx(ctx, options)
	if err != nil {
		return []StepReport{infrastructureStep("begin", "could not start a transaction in the private cluster")}, false
	}
	defer rollback(tx)
	return runSteps(ctx, tx, steps, Client{})
}

func overlap(ctx context.Context, cluster *Cluster, plan Plan, clients []Client) ([]ClientReport, int, bool) {
	results := make([]ClientReport, len(clients))
	connections := make([]*pgx.Conn, 0, len(clients))
	txs := make([]pgx.Tx, 0, len(clients))
	backends := make(map[uint32]bool)
	defer func() {
		for _, tx := range txs {
			rollback(tx)
		}
		for _, conn := range connections {
			closeConnection(conn)
		}
	}()

	for i, client := range clients {
		results[i] = ClientReport{ID: client.ID, Version: client.Version, Probe: client.Probe, Status: "pending"}
	}
	for i := range clients {
		conn, err := cluster.connect(ctx, planDatabase, planUser)
		if err != nil {
			results[i].Status = "error"
			results[i].Steps = []StepReport{infrastructureStep("connect", "could not open a private PostgreSQL connection")}
			return results, 0, false
		}
		connections = append(connections, conn)
		tx, err := conn.Begin(ctx)
		if err != nil {
			results[i].Status = "error"
			results[i].Steps = []StepReport{infrastructureStep("begin", "could not start a transaction in the private cluster")}
			return results, 0, false
		}
		backends[conn.PgConn().PID()] = true
		txs = append(txs, tx)
	}

	start := make(chan struct{})
	var wait sync.WaitGroup
	for i, client := range clients {
		wait.Go(func() {
			<-start
			steps, success := runSteps(ctx, txs[i], plan.Apps[client.Version][client.Probe], client)
			if !success {
				rollback(txs[i])
			}
			results[i].Steps = steps
			results[i].Status = resultStatus(steps)
		})
	}
	close(start)
	wait.Wait()
	for _, result := range results {
		if result.Status != "passed" {
			return results, len(backends), false
		}
	}
	return results, len(backends), true
}

func runPlan(parent context.Context, cluster *Cluster, plan Plan) (Report, error) {
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	ctx, cancelCause := context.WithCancelCause(ctx)
	defer cancelCause(nil)

	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if !cluster.withinBudget() {
					cancelCause(errors.New("private cluster exceeded its disk budget or could not be measured"))
					return
				}
			}
		}
	}()
	defer func() { cancelCause(nil); <-monitorDone }()

	report := Report{Version: 1, Title: plan.Title, Status: "passed", Phases: make([]PhaseReport, len(plan.Phases))}
	for i, phase := range plan.Phases {
		report.Phases[i] = PhaseReport{ID: phase.ID, Status: "pending"}
	}
	conn, err := cluster.connect(ctx, planDatabase, planUser)
	if err != nil {
		return report, err
	}
	err = conn.QueryRow(ctx, "SHOW server_version").Scan(&report.PostgreSQL)
	closeConnection(conn)
	if err != nil {
		return report, errors.New("could not read the private PostgreSQL version")
	}

	var passed bool
	report.Setup, passed = executeTransaction(ctx, cluster, plan.Setup, false)
	if !passed {
		if err := cluster.executionLimit(ctx); err != nil {
			return report, err
		}
		if resultStatus(report.Setup) == "error" {
			return report, errors.New("private PostgreSQL failed during fixture setup")
		}
		report.Status = "failed"
		report.FirstFailure = "setup"
		return report, nil
	}
	for i, phase := range plan.Phases {
		next := &report.Phases[i]
		next.Status = "passed"
		next.Migration, passed = executeTransaction(ctx, cluster, phase.Migration, false)
		if passed {
			next.Clients, next.ConcurrentBackends, passed = overlap(ctx, cluster, plan, phase.Clients)
		}
		if passed {
			next.Assertions, passed = executeTransaction(ctx, cluster, phase.Assertions, true)
		}
		if err := cluster.executionLimit(ctx); err != nil {
			next.Status = "error"
			return report, fmt.Errorf("rehearsal interrupted in %s: %w", phase.ID, err)
		}
		if !passed {
			infrastructureFailure := resultStatus(next.Migration) == "error" || resultStatus(next.Assertions) == "error"
			for _, client := range next.Clients {
				infrastructureFailure = infrastructureFailure || client.Status == "error"
			}
			if infrastructureFailure {
				next.Status = "error"
				return report, fmt.Errorf("private PostgreSQL failed during phase %s", phase.ID)
			}
			next.Status, report.Status, report.FirstFailure = "failed", "failed", phase.ID
			break
		}
	}
	return report, nil
}
