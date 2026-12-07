// Package migrations embeds the SQL DDL shipped with golog-server.
//
// The files under mysql/ and goldendb/ are byte-identical copies of
// docs/ddl/mysql (GoldenDB currently shares the MySQL DDL), and postgres/ is a
// byte-identical copy of docs/ddl/postgres; a test enforces that they never
// drift. Production tables are pre-created by a DBA (the application account
// only has DML), so the embedded copies are used by the golog-ddl CLI and by
// dev/test schema setup helpers only.
package migrations

import (
	"embed"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// FS holds the embedded DDL, laid out as <dialect>/<file>.
//
//go:embed mysql/* goldendb/* postgres/*
var FS embed.FS

// Dialect directory names.
const (
	// DirMySQL is the MySQL 8.0 dialect directory (dev/CI).
	DirMySQL = "mysql"
	// DirGoldenDB is the GoldenDB dialect directory (production target).
	DirGoldenDB = "goldendb"
	// DirPostgres is the PostgreSQL dialect directory (portable alternative
	// target; the DDL is a per-column translation of DirMySQL, see
	// docs/ddl/postgres/README.md).
	DirPostgres = "postgres"
)

// Day table template file names.
const (
	// LogDayTableTemplate is the log hot day-table template file name.
	LogDayTableTemplate = "log_hot.sql.tmpl"
	// SpanDayTableTemplate is the span hot day-table template file name.
	SpanDayTableTemplate = "span_hot.sql.tmpl"
)

// Day-table kinds, as used in file names and by the golog-ddl CLI.
const (
	// KindLog selects the log hot day-table family (log_hot_YYYYMMDD).
	KindLog = "log"
	// KindSpan selects the span hot day-table family (span_hot_YYYYMMDD).
	KindSpan = "span"
)

// DayTableDatePlaceholder is replaced by RenderDayTable.
const DayTableDatePlaceholder = "${YYYYMMDD}"

// File is one embedded DDL file.
type File struct {
	// Path is the FS-relative path, e.g. "mysql/001_meta.sql".
	Path string
	// Name is the base name, e.g. "001_meta.sql".
	Name string
	// SQL is the file content.
	SQL string
}

// NormalizeDialect maps a dialect name to its embedded directory name. An empty
// name selects MySQL (the development/CI default). PostgreSQL accepts the
// aliases "postgresql" and "pg".
func NormalizeDialect(dialect string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(dialect)) {
	case "", DirMySQL:
		return DirMySQL, nil
	case DirGoldenDB:
		return DirGoldenDB, nil
	case DirPostgres, "postgresql", "pg":
		return DirPostgres, nil
	default:
		return "", fmt.Errorf("migrations: unknown dialect %q (want %q, %q or %q)",
			dialect, DirMySQL, DirGoldenDB, DirPostgres)
	}
}

// staticNameRe matches the ordered static migration file names (NNN_*.sql).
var staticNameRe = regexp.MustCompile(`^[0-9]{3}_[a-z0-9_]+\.sql$`)

// Static returns the embedded static (non-daily) DDL files for dialect, in file
// name order. Dialect "" means MySQL.
func Static(dialect string) ([]File, error) { return StaticFS(FS, dialect) }

// StaticFS is Static for an arbitrary file system laid out like FS.
func StaticFS(fsys fs.FS, dialect string) ([]File, error) {
	dir, err := NormalizeDialect(dialect)
	if err != nil {
		return nil, err
	}
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, fmt.Errorf("migrations: read %s: %w", dir, err)
	}
	files := make([]File, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !staticNameRe.MatchString(e.Name()) {
			continue
		}
		path := dir + "/" + e.Name()
		b, err := fs.ReadFile(fsys, path)
		if err != nil {
			return nil, fmt.Errorf("migrations: read %s: %w", path, err)
		}
		files = append(files, File{Path: path, Name: e.Name(), SQL: string(b)})
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("migrations: no static DDL files in %s", dir)
	}
	// fs.ReadDir already sorts by file name; sort again to not depend on it.
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return files, nil
}

var createTableRe = regexp.MustCompile("(?is)\\bCREATE\\s+TABLE\\s+IF\\s+NOT\\s+EXISTS\\s+`?([a-z0-9_]+)`?")

// StaticTableNames returns the names of the tables created by the static DDL,
// in statement order.
func StaticTableNames(dialect string) ([]string, error) {
	return StaticTableNamesFS(FS, dialect)
}

// StaticTableNamesFS is StaticTableNames for an arbitrary file system.
func StaticTableNamesFS(fsys fs.FS, dialect string) ([]string, error) {
	files, err := StaticFS(fsys, dialect)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, f := range files {
		for _, stmt := range SplitStatements(f.SQL) {
			m := createTableRe.FindStringSubmatch(stmt)
			if m == nil {
				continue
			}
			names = append(names, strings.ToLower(m[1]))
		}
	}
	if len(names) == 0 {
		return nil, fmt.Errorf("migrations: no CREATE TABLE statements found for dialect %q", dialect)
	}
	return names, nil
}

// DayTableTemplates returns the raw (unrendered) log and span day-table
// templates for dialect.
func DayTableTemplates(dialect string) (logTmpl, spanTmpl string, err error) {
	return DayTableTemplatesFS(FS, dialect)
}

// DayTableTemplatesFS is DayTableTemplates for an arbitrary file system.
func DayTableTemplatesFS(fsys fs.FS, dialect string) (logTmpl, spanTmpl string, err error) {
	logTmpl, err = DayTableTemplateFS(fsys, dialect, KindLog)
	if err != nil {
		return "", "", err
	}
	spanTmpl, err = DayTableTemplateFS(fsys, dialect, KindSpan)
	if err != nil {
		return "", "", err
	}
	return logTmpl, spanTmpl, nil
}

// DayTableTemplate returns the raw day-table template for one kind
// (KindLog or KindSpan).
func DayTableTemplate(dialect, kind string) (string, error) {
	return DayTableTemplateFS(FS, dialect, kind)
}

// DayTableTemplateFS is DayTableTemplate for an arbitrary file system.
func DayTableTemplateFS(fsys fs.FS, dialect, kind string) (string, error) {
	dir, err := NormalizeDialect(dialect)
	if err != nil {
		return "", err
	}
	var name string
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case KindLog:
		name = LogDayTableTemplate
	case KindSpan:
		name = SpanDayTableTemplate
	default:
		return "", fmt.Errorf("migrations: unknown day-table kind %q (want %q or %q)", kind, KindLog, KindSpan)
	}
	b, err := fs.ReadFile(fsys, dir+"/"+name)
	if err != nil {
		return "", fmt.Errorf("migrations: read %s/%s: %w", dir, name, err)
	}
	return string(b), nil
}

// RenderDayTable replaces every DayTableDatePlaceholder in tmpl with yyyymmdd.
// yyyymmdd must be exactly eight ASCII digits.
func RenderDayTable(tmpl, yyyymmdd string) (string, error) {
	if len(yyyymmdd) != 8 {
		return "", fmt.Errorf("migrations: invalid day %q (want 8 digits, YYYYMMDD)", yyyymmdd)
	}
	if _, err := strconv.Atoi(yyyymmdd); err != nil {
		return "", fmt.Errorf("migrations: invalid day %q (want 8 digits, YYYYMMDD)", yyyymmdd)
	}
	for i := 0; i < len(yyyymmdd); i++ {
		if yyyymmdd[i] < '0' || yyyymmdd[i] > '9' {
			return "", fmt.Errorf("migrations: invalid day %q (want 8 digits, YYYYMMDD)", yyyymmdd)
		}
	}
	if !strings.Contains(tmpl, DayTableDatePlaceholder) {
		return "", fmt.Errorf("migrations: template has no %s placeholder", DayTableDatePlaceholder)
	}
	return strings.ReplaceAll(tmpl, DayTableDatePlaceholder, yyyymmdd), nil
}

// RenderDayTableSQL renders the day-table DDL for one kind and date as an
// executable script (comments stripped, one or more statements, each terminated
// by ";"). MySQL/GoldenDB day tables are a single CREATE TABLE (indexes inline);
// PostgreSQL also needs the standalone CREATE INDEX statements of the template.
func RenderDayTableSQL(dialect, kind, yyyymmdd string) (string, error) {
	tmpl, err := DayTableTemplate(dialect, kind)
	if err != nil {
		return "", err
	}
	rendered, err := RenderDayTable(tmpl, yyyymmdd)
	if err != nil {
		return "", err
	}
	stmts := SplitStatements(rendered)
	if len(stmts) == 0 {
		return "", fmt.Errorf("migrations: day-table template for %q rendered no SQL", kind)
	}
	parts := make([]string, 0, len(stmts))
	for _, stmt := range stmts {
		ddl := StripComments(stmt)
		if ddl == "" {
			continue
		}
		parts = append(parts, ddl)
	}
	if len(parts) == 0 {
		return "", fmt.Errorf("migrations: day-table template for %q rendered no SQL", kind)
	}
	return strings.Join(parts, "\n"), nil
}
