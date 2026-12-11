package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

const version = "0.1.0"

func usage(out io.Writer) {
	fmt.Fprintln(out, "Usage:")
	fmt.Fprintln(out, "  schema-trestle run [--pg-bin DIR] [--format text|json] PLAN.json")
	fmt.Fprintln(out, "  schema-trestle validate PLAN.json")
	fmt.Fprintln(out, "  schema-trestle version")
	fmt.Fprintln(out, "\nRun a migration rehearsal in a new private PostgreSQL cluster.")
}

func writeReport(out io.Writer, report Report, format string) error {
	if format == "json" {
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(report)
	}

	failure := &writeErrors{target: out}
	failure.printf("%s\nPostgreSQL %s\n\n", report.Title, report.PostgreSQL)
	writeSteps := func(prefix string, reports []StepReport) {
		for _, step := range reports {
			if step.Status != "failed" && step.Status != "error" {
				continue
			}
			if step.SQLState != "" {
				failure.printf("    %s %s [%s] %s\n", prefix, step.ID, step.SQLState, step.Reason)
			} else {
				failure.printf("    %s %s: %s\n", prefix, step.ID, step.Reason)
			}
		}
	}
	writeSteps("setup", report.Setup)
	for _, phase := range report.Phases {
		failure.printf("%-8s %s", phase.Status, phase.ID)
		if phase.ConcurrentBackends > 0 {
			failure.printf("  (%d concurrent PostgreSQL backends)", phase.ConcurrentBackends)
		}
		failure.printf("\n")
		writeSteps("migration", phase.Migration)
		for _, client := range phase.Clients {
			writeSteps(client.Version+"/"+client.ID, client.Steps)
		}
		writeSteps("assertion", phase.Assertions)
	}
	if report.FirstFailure != "" {
		failure.printf("\nFirst failure: %s\n", report.FirstFailure)
	}
	return failure.err
}

type writeErrors struct {
	target io.Writer
	err    error
}

func (w *writeErrors) printf(format string, values ...any) {
	if w.err == nil {
		_, w.err = fmt.Fprintf(w.target, format, values...)
	}
}

func run(ctx context.Context, args []string, out, diagnostics io.Writer) int {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		usage(out)
		return 0
	}
	command := args[0]
	if command == "version" || command == "--version" {
		fmt.Fprintln(out, "schema-trestle "+version)
		return 0
	}
	if command != "run" && command != "validate" {
		usage(diagnostics)
		return 2
	}
	bin, format := "", "text"
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	flags.Usage = func() { usage(diagnostics) }
	if command == "run" {
		flags.StringVar(&bin, "pg-bin", "", "directory containing PostgreSQL initdb and postgres")
		flags.StringVar(&format, "format", "text", "report format: text or json")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 1 || format != "text" && format != "json" {
		usage(diagnostics)
		return 2
	}
	plan, err := loadPlan(flags.Arg(0))
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 2
	}
	if command == "validate" {
		fmt.Fprintf(out, "Valid plan with %d phases.\n", len(plan.Phases))
		return 0
	}
	cluster, err := newCluster(ctx, bin)
	if err != nil {
		fmt.Fprintln(diagnostics, err)
		return 2
	}
	report, runErr := runPlan(ctx, cluster, plan)
	stopErr := cluster.close()
	if runErr != nil || stopErr != nil {
		report.Status = "error"
		fmt.Fprintln(diagnostics, errors.Join(runErr, stopErr))
	}
	if err := writeReport(out, report, format); err != nil {
		fmt.Fprintln(diagnostics, "could not write the report")
		return 2
	}
	switch report.Status {
	case "passed":
		return 0
	case "failed":
		return 1
	default:
		return 2
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}
