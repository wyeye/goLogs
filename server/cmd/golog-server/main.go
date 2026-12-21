// Command golog-server is the single goLogs server binary. One binary serves
// every deployment role, selected with --roles (docs/architecture.md §2.2,
// docs/decisions.md D-10):
//
//	golog-server [--config file] [--roles a,b,c|all] [--auto-migrate] [--version]
//	golog-server config-check [--config file]
//
// The composition root lives here: it loads the configuration, opens the three
// middlewares (MySQL/GoldenDB, Redis, S3), claims the snowflake node id and
// assembles only the components of the selected roles (docs/architecture.md §6).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"

	"github.com/wyeye/goLogs/server/internal/platform/config"
)

// version is the build version; the Dockerfile sets it with
// -ldflags "-X main.version=..." and it defaults to "dev" for local builds.
var version = "dev"

// defaultConfigPath is used when --config is not given.
const defaultConfigPath = "golog.yaml"

// usage is printed by -h/--help and on flag errors.
const usage = `golog-server is the goLogs log and tracing server.

Usage:
  golog-server [flags]
  golog-server config-check [--config file]
  golog-server backfill-hot [--config file] (--gaps | --from T --to T) [--dry-run]

Subcommands:
  config-check      validate the configuration and print it (secrets redacted)
  backfill-hot      replay hot rows (WARN+ logs, spans) from the S3 segments into
                    the hot day tables: --gaps replays (and then clears) the
                    intervals the indexer skipped while a day table was missing;
                    --from/--to (RFC3339 or epoch ms, receive time) replays a
                    given interval. The day tables must exist.

Flags:
  --config file     configuration file (default "golog.yaml", env GOLOG_CONFIG)
  --roles a,b,c     override the configured roles (collector, chunker, indexer,
                    compactor, retention, query or "all")
  --auto-migrate    development only: create missing tables (static DDL and the
                    upcoming hot day tables) and expose POST /api/v1/ops/flush
  --dev             explicitly enable development mode (relaxes secret checks
                    and operational endpoint protection; never use in production)
  --version         print the version and exit
`

// main runs the process and exits with its status code.
func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// options are the parsed command line flags.
type options struct {
	configPath  string
	roles       string
	autoMigrate bool
	dev         bool
	version     bool
	help        bool
	backfill    backfillOptions
}

// run executes one golog-server invocation and returns the process exit code.
// It is separated from main so tests can drive it without a subprocess.
func run(args []string, stdout, stderr io.Writer) int {
	// The "config-check" subcommand may precede the flags.
	command := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		command = args[0]
		args = args[1:]
	}
	if command != "" && command != "config-check" && command != "backfill-hot" {
		fmt.Fprintf(stderr, "golog-server: unknown command %q\n\n%s", command, usage)
		return 2
	}

	opts, err := parseFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, usage)
			return 0
		}
		fmt.Fprintf(stderr, "golog-server: %v\n", err)
		return 2
	}
	if opts.help {
		fmt.Fprint(stdout, usage)
		return 0
	}
	if opts.version {
		fmt.Fprintf(stdout, "golog-server %s (%s %s/%s)\n", version, runtime.Version(), runtime.GOOS, runtime.GOARCH)
		return 0
	}
	if opts.configPath == "" {
		opts.configPath = os.Getenv("GOLOG_CONFIG")
	}
	if opts.configPath == "" {
		opts.configPath = defaultConfigPath
	}

	// --roles is applied while loading, so a config file may omit the roles
	// list in role-specific deployments.
	var roleOverride []string
	if strings.TrimSpace(opts.roles) != "" {
		roles, rerr := config.ParseRoles(opts.roles)
		if rerr != nil {
			fmt.Fprintf(stderr, "golog-server: --roles: %v\n", rerr)
			return 2
		}
		roleOverride = roles.Names()
	}
	var devOverride *bool
	if opts.dev || opts.autoMigrate {
		dev := true
		devOverride = &dev
	}
	cfg, err := config.LoadWithOptions(opts.configPath, config.LoadOptions{Roles: roleOverride, Dev: devOverride})
	if err != nil {
		fmt.Fprintf(stderr, "golog-server: %v\n", err)
		return 1
	}

	// database.ddl_dsn is only used lazily (an hourly day-table check), so a typo
	// would otherwise go unnoticed until no table is created: reject it here for
	// both config-check and a normal start (Start re-checks it as well).
	if err := checkDDLDSN(cfg); err != nil {
		fmt.Fprintf(stderr, "golog-server: %v\n", err)
		return 1
	}

	if command == "config-check" {
		for _, warning := range cfg.InsecureWarnings() {
			fmt.Fprintf(stderr, "warning: %s\n", warning)
		}
		fmt.Fprintf(stdout, "configuration %s is valid (secrets are redacted)\n\n%s", opts.configPath, cfg)
		return 0
	}

	logger, err := newProcessLogger(cfg)
	if err != nil {
		fmt.Fprintf(stderr, "golog-server: %v\n", err)
		return 1
	}

	if command == "backfill-hot" {
		if !opts.backfill.gaps && (opts.backfill.from == "" || opts.backfill.to == "") {
			fmt.Fprint(stderr, "golog-server: backfill-hot needs --gaps or both --from and --to\n")
			return 2
		}
		bctx, bstop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
		defer bstop()
		if err := runBackfill(bctx, cfg, opts.backfill, logger, stdout); err != nil {
			fmt.Fprintf(stderr, "golog-server: backfill-hot: %v\n", err)
			return 1
		}
		return 0
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	app, err := Start(ctx, cfg, Options{AutoMigrate: opts.autoMigrate, Dev: opts.dev || opts.autoMigrate, Version: version})
	if err != nil {
		logger.Error("startup failed", "err", err)
		fmt.Fprintf(stderr, "golog-server: startup failed: %v\n", err)
		return 1
	}
	logger.Info("golog-server started",
		"version", version, "addr", app.Addr(), "roles", cfg.Roles.String(), "node_id", cfg.Node.ID)

	if err := app.Wait(); err != nil {
		logger.Error("golog-server stopped with an error", "err", err)
		return 1
	}
	logger.Info("golog-server stopped")
	return 0
}

// parseFlags parses the command line flags.
func parseFlags(args []string, stderr io.Writer) (options, error) {
	var opts options
	fs := flag.NewFlagSet("golog-server", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { fmt.Fprint(stderr, usage) }
	fs.StringVar(&opts.configPath, "config", "", "configuration file (default golog.yaml)")
	fs.StringVar(&opts.roles, "roles", "", "override the configured roles")
	fs.BoolVar(&opts.autoMigrate, "auto-migrate", false, "development: create missing tables")
	fs.BoolVar(&opts.dev, "dev", false, "development mode: allow dev-only settings and relaxed secret checks")
	fs.BoolVar(&opts.version, "version", false, "print the version and exit")
	fs.BoolVar(&opts.help, "help", false, "print usage and exit")
	fs.StringVar(&opts.backfill.from, "from", "", "backfill-hot: start of the receive interval (RFC3339 or epoch ms)")
	fs.StringVar(&opts.backfill.to, "to", "", "backfill-hot: end of the receive interval (exclusive)")
	fs.BoolVar(&opts.backfill.gaps, "gaps", false, "backfill-hot: replay the intervals recorded by the indexer")
	fs.BoolVar(&opts.backfill.dryRun, "dry-run", false, "backfill-hot: read and count, write nothing")
	if err := fs.Parse(args); err != nil {
		return opts, err
	}
	if fs.NArg() > 0 {
		return opts, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	return opts, nil
}
