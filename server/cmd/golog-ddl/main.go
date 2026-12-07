// Command golog-ddl generates and verifies the goLogs relational DDL scripts.
//
// Production tables are pre-created by a DBA and the application account only
// has DML rights (docs/storage.md §4.2), so this CLI is the hand-off tool between
// golog-server and the DBA:
//
//	golog-ddl static  [--dialect mysql|goldendb|postgres]
//	golog-ddl plan    --from YYYY-MM-DD --days N [--tz ..] [--dialect ..] [--kinds log,span] [--with-static]
//	golog-ddl expire  --keep-days N [--today YYYY-MM-DD] [--dsn DSN | --from --to] [--tz ..] [--dialect ..] [--kinds ..]
//	golog-ddl check   --dsn DSN [--lookahead 3] [--today YYYY-MM-DD] [--tz ..] [--dialect ..] [--kinds ..]
//	golog-ddl apply   --dsn DSN [--from YYYY-MM-DD] [--days 4] [--with-static] [--dry-run] [--tz ..] [--dialect ..] [--kinds ..]
//
// The command is pure standard library apart from the shared server packages:
// only the DSN based modes (expire --dsn, check, apply) talk to a database.
// apply is the only command that executes DDL, and it only ever creates tables
// (idempotent CREATE ... IF NOT EXISTS); it never drops or alters one.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

// Exit codes.
const (
	// exitOK means the command succeeded (check: every table exists).
	exitOK = 0
	// exitError means the command failed (bad DSN, database error, ...).
	exitError = 1
	// exitUsage means the arguments were invalid.
	exitUsage = 2
	// exitMissing is returned by "check" when tables are missing.
	exitMissing = 2
)

// dateLayout is the YYYY-MM-DD layout used for every date flag.
const dateLayout = "2006-01-02"

// daySuffixLayout is the YYYYMMDD layout used in day-table names.
const daySuffixLayout = "20060102"

const usage = `golog-ddl generates and verifies the goLogs relational DDL scripts.

Usage:
  golog-ddl <command> [flags]

Commands:
  static   print the static (non-daily) DDL for a dialect
  plan     print CREATE TABLE statements for a range of hot day tables
  expire   print DROP TABLE statements for expired hot day tables
  check    verify that the static tables and upcoming day tables exist
  apply    create the missing day tables (and, with --with-static, the static tables) in --dsn

Common flags:
  --dialect mysql|goldendb|postgres
                             SQL dialect (default mysql)
  --tz Asia/Shanghai         bucket time zone of the day-table date (default Asia/Shanghai)
  --kinds log,span           day-table kinds to handle (default log,span)

Examples:
  golog-ddl plan --from 2025-01-01 --days 30 --with-static
  golog-ddl expire --keep-days 7 --dsn 'user:pass@tcp(127.0.0.1:3306)/golog'
  golog-ddl check --dsn 'user:pass@tcp(127.0.0.1:3306)/golog' --lookahead 3
  golog-ddl apply --dsn 'ddl_user:pass@tcp(127.0.0.1:3306)/golog' --days 7
  golog-ddl plan --dialect postgres --from 2025-01-01 --days 30 --with-static

Run "golog-ddl <command> -h" for the flags of one command.
`

// main runs the CLI and exits with its status code.
func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

// run dispatches one CLI invocation and returns the process exit code.
func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	switch args[0] {
	case "help", "-h", "--help", "-help":
		fmt.Fprint(stdout, usage)
		return exitOK
	case "static":
		return runStatic(args[1:], stdout, stderr)
	case "plan":
		return runPlan(args[1:], stdout, stderr)
	case "expire":
		return runExpire(args[1:], stdout, stderr)
	case "check":
		return runCheck(args[1:], stdout, stderr)
	case "apply":
		return runApply(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "golog-ddl: unknown command %q\n\n%s", args[0], usage)
		return exitUsage
	}
}

// fail prints an error prefixed with the program name and returns code.
func fail(stderr io.Writer, code int, format string, args ...any) int {
	fmt.Fprintf(stderr, "golog-ddl: "+format+"\n", args...)
	return code
}

// newFlagSet builds a flag set that reports errors to stderr.
func newFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// parseFlags parses args and maps flag errors to exit codes: "-h" succeeds (the
// usage text was already written to the flag set output), a bad flag is a usage
// error.
func parseFlags(fs *flag.FlagSet, args []string) (code int, ok bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return exitOK, false
		}
		return exitUsage, false
	}
	return exitOK, true
}
