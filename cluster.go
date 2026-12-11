package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	clusterPort      = 5432
	adminUser        = "trestle_admin"
	planUser         = "trestle_plan"
	planDatabase     = "trestle_rehearsal"
	clusterByteLimit = 256 << 20
)

type Cluster struct {
	root    string
	data    string
	socket  string
	bin     string
	process *os.Process
	done    chan struct{}
}

func resolveBinaries(dir string) (string, error) {
	if dir == "" {
		binary, err := exec.LookPath("initdb")
		if err != nil {
			return "", errors.New("provide --pg-bin or put PostgreSQL initdb and postgres on PATH")
		}
		resolved, err := filepath.EvalSymlinks(binary)
		if err != nil {
			return "", errors.New("cannot resolve PostgreSQL initdb")
		}
		dir = filepath.Dir(resolved)
	}
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return "", errors.New("cannot resolve the PostgreSQL binary directory")
	}
	for _, name := range []string{"initdb", "postgres"} {
		info, err := os.Stat(filepath.Join(absolute, name))
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			return "", fmt.Errorf("missing executable %s in the PostgreSQL binary directory", name)
		}
	}
	return absolute, nil
}

func newCluster(ctx context.Context, bin string) (*Cluster, error) {
	dir, err := resolveBinaries(bin)
	if err != nil {
		return nil, err
	}
	root, err := os.MkdirTemp("/tmp", "schema-trestle-")
	if err != nil {
		return nil, fmt.Errorf("create private cluster directory: %w", err)
	}
	cluster := &Cluster{root: root, bin: dir, data: filepath.Join(root, "data"), socket: filepath.Join(root, "socket")}
	if err := cluster.start(ctx); err != nil {
		return nil, errors.Join(err, cluster.close())
	}
	return cluster, nil
}

func (c *Cluster) environment() []string {
	return []string{"PATH=" + c.bin + ":/usr/bin:/bin", "LC_ALL=C", "TZ=UTC"}
}

func (c *Cluster) start(ctx context.Context) error {
	if err := os.Mkdir(c.socket, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(c.root, "pg_service.conf"), []byte("[trestle]\n"), 0o600); err != nil {
		return err
	}
	init := exec.CommandContext(ctx, filepath.Join(c.bin, "initdb"), "-D", c.data, "--username="+adminUser,
		"--auth-local=trust", "--auth-host=reject", "--locale=C", "--encoding=UTF8", "--no-instructions")
	init.Env = c.environment()
	if err := init.Run(); err != nil {
		return fmt.Errorf("initdb did not finish successfully: %w", err)
	}
	config := "listen_addresses = ''\nport = 5432\nunix_socket_directories = '" + c.socket + "'\n" +
		"unix_socket_permissions = 0700\nmax_connections = 14\nshared_buffers = 16MB\n" +
		"work_mem = 1MB\nmax_parallel_workers = 0\nautovacuum = off\n" +
		"logging_collector = off\nlog_destination = 'stderr'\n" +
		"log_statement = 'none'\nlog_min_error_statement = 'panic'\n"
	if err := os.WriteFile(filepath.Join(c.data, "postgresql.auto.conf"), []byte(config), 0o600); err != nil {
		return err
	}
	// Backend diagnostics can include SQL or row values. Keep its streams
	// discarded and report only the runner's sanitized PostgreSQL outcomes.
	server := exec.Command(filepath.Join(c.bin, "postgres"), "-D", c.data)
	server.Env = c.environment()
	if err := server.Start(); err != nil {
		return fmt.Errorf("could not start PostgreSQL: %w", err)
	}
	c.process = server.Process
	c.done = make(chan struct{})
	go func() {
		_ = server.Wait()
		close(c.done)
	}()
	connection, err := c.awaitReady(ctx)
	if err != nil {
		return err
	}
	defer closeConnection(connection)
	for _, statement := range []string{
		"CREATE ROLE " + planUser + " LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION",
		"CREATE DATABASE " + planDatabase + " OWNER " + planUser + " TEMPLATE template0",
		"REVOKE CONNECT ON DATABASE postgres, template1 FROM PUBLIC",
		"ALTER ROLE " + planUser + " SET temp_file_limit = '16MB'",
	} {
		if _, err := connection.Exec(ctx, statement); err != nil {
			return errors.New("could not provision the isolated plan role and database")
		}
	}
	return nil
}

func (c *Cluster) awaitReady(parent context.Context) (*pgx.Conn, error) {
	ctx, cancel := context.WithTimeout(parent, 9*time.Second)
	defer cancel()
	ticker := time.NewTicker(60 * time.Millisecond)
	defer ticker.Stop()
	for {
		connection, err := c.connect(ctx, "postgres", adminUser)
		if err == nil {
			return connection, nil
		}
		select {
		case <-c.done:
			return nil, errors.New("private PostgreSQL process exited before connecting")
		case <-ctx.Done():
			return nil, errors.New("private PostgreSQL did not become ready")
		case <-ticker.C:
		}
	}
}

func (c *Cluster) connect(ctx context.Context, database, user string) (*pgx.Conn, error) {
	config, err := pgx.ParseConfig("service=trestle servicefile=" + filepath.Join(c.root, "pg_service.conf") +
		" host=" + c.socket + " port=" + strconv.Itoa(clusterPort) + " dbname=" + database + " user=" + user +
		" sslmode=disable target_session_attrs=any connect_timeout=2 passfile=/dev/null")
	if err != nil {
		return nil, errors.New("could not configure the private PostgreSQL connection")
	}
	config.Password = ""
	config.Fallbacks = nil
	config.TLSConfig = nil
	config.DefaultQueryExecMode = pgx.QueryExecModeExec
	config.RuntimeParams = map[string]string{
		"application_name": "schema-trestle", "statement_timeout": "2000",
		"lock_timeout": "750", "idle_in_transaction_session_timeout": "4000",
	}
	wanted := filepath.Join(c.socket, ".s.PGSQL."+strconv.Itoa(clusterPort))
	config.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		if network != "unix" || address != wanted {
			return nil, errors.New("connection refused outside the generated Unix socket")
		}
		return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, network, address)
	}
	connection, err := pgx.ConnectConfig(ctx, config)
	if err != nil {
		return nil, errors.New("could not open a connection to the private PostgreSQL socket")
	}
	return connection, nil
}

func closeConnection(connection *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = connection.Close(ctx)
}

func (c *Cluster) close() error {
	if c.process != nil {
		if err := c.process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return fmt.Errorf("could not stop private PostgreSQL; retained %s", c.root)
		}
		timeout := time.NewTimer(8 * time.Second)
		defer timeout.Stop()
		select {
		case <-c.done:
		case <-timeout.C:
			return fmt.Errorf("private PostgreSQL did not stop; retained %s", c.root)
		}
	}
	if err := os.RemoveAll(c.root); err != nil {
		return fmt.Errorf("could not remove private cluster directory %s", c.root)
	}
	return nil
}

func (c *Cluster) withinBudget() bool {
	var total int64
	return filepath.WalkDir(c.root, func(_ string, entry fs.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) {
			return nil // PostgreSQL can remove a transient file during the walk.
		}
		if err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return nil
		}
		info, err := entry.Info()
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		total += info.Size()
		if total > clusterByteLimit {
			return errors.New("private cluster exceeds its disk budget")
		}
		return nil
	}) == nil
}

func (c *Cluster) executionLimit(ctx context.Context) error {
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	if !c.withinBudget() {
		return errors.New("private cluster exceeded its disk budget or could not be measured")
	}
	return context.Cause(ctx)
}
