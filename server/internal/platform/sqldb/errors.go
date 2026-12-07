package sqldb

import (
	"errors"
	"fmt"
	"regexp"
)

// ErrInvalidIdentifier is wrapped by every identifier validation error.
var ErrInvalidIdentifier = errors.New("sqldb: invalid identifier")

// tableNameRe is the accepted table name shape: lower-case, digits and
// underscores, 1..64 characters (docs/storage.md §2.1: all names lower-case
// because GoldenDB/MySQL run with lower_case_table_names=1).
var tableNameRe = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

// ValidateTableName reports whether name is a safe, lower-case SQL identifier
// suitable for interpolation into SQL text (table names cannot be bound as
// parameters). It rejects anything that could change the statement structure,
// including backticks, dots, spaces and upper-case letters.
func ValidateTableName(name string) error {
	if !tableNameRe.MatchString(name) {
		return fmt.Errorf("%w: table name %q (want ^[a-z0-9_]{1,64}$)", ErrInvalidIdentifier, name)
	}
	return nil
}

// validateColumnName validates a column name. The accepted shape is the same as
// for table names.
func validateColumnName(name string) error {
	if !tableNameRe.MatchString(name) {
		return fmt.Errorf("%w: column name %q (want ^[a-z0-9_]{1,64}$)", ErrInvalidIdentifier, name)
	}
	return nil
}

// TableMissingError reports that a table required by an operation does not
// exist. The HotIndexer relies on it to back off and retry instead of dropping
// data (docs/storage.md §4.4).
type TableMissingError struct {
	// Table is the missing table name.
	Table string
	// Err is the underlying driver error (MySQL 1146), if any.
	Err error
}

// Error implements error.
func (e *TableMissingError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Err != nil {
		return fmt.Sprintf("sqldb: table %q does not exist: %v", e.Table, e.Err)
	}
	return fmt.Sprintf("sqldb: table %q does not exist", e.Table)
}

// Unwrap returns the underlying driver error so errors.Is/As can traverse it.
func (e *TableMissingError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}
