package mysql

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/wyeye/goLogs/server/internal/access/domain"
	"github.com/wyeye/goLogs/server/internal/platform/sqldb"
	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// kernelLevel converts the TINYINT level columns into a kernel.Level.
func kernelLevel(v sql.NullInt64) kernel.Level { return kernel.Level(uint8(v.Int64)) }

// intPtrFromNull converts a nullable INT column into a *int (ratio_ppm).
func intPtrFromNull(v sql.NullInt64) *int {
	if !v.Valid {
		return nil
	}
	out := int(v.Int64)
	return &out
}

// nullableRatio converts the SAMPLE ratio pointer into a driver value.
func nullableRatio(p *int) any {
	if p == nil {
		return nil
	}
	return int64(*p)
}

// scanRule scans the ruleColumns of one row.
func scanRule(sc interface{ Scan(...any) error }) (domain.SamplingRule, error) {
	var (
		rule    domain.SamplingRule
		levelIn sql.NullInt64
		levelAx sql.NullInt64
		action  sql.NullInt64
		ratio   sql.NullInt64
		enabled sql.NullInt64
	)
	err := sc.Scan(&rule.ID, &rule.AppID, &rule.Service, &rule.Priority, &levelIn, &levelAx, &action, &ratio, &enabled, &rule.CreatedUS, &rule.UpdatedUS)
	if err != nil {
		return domain.SamplingRule{}, err
	}
	rule.LevelMin = kernelLevel(levelIn)
	rule.LevelMax = kernelLevel(levelAx)
	rule.Action = domain.SamplingAction(uint8(action.Int64))
	rule.RatioPPM = intPtrFromNull(ratio)
	rule.Enabled = enabled.Int64 != 0
	return rule, nil
}

// ReplaceAll implements domain.SamplingRuleRepository: DELETE + INSERT run in one
// READ COMMITTED transaction, so a failing replacement leaves the previous rule
// set untouched.
func (s *Store) ReplaceAll(ctx context.Context, appID int64, rules []domain.SamplingRule) error {
	if err := ctxErr(ctx); err != nil {
		return err
	}
	return s.db.WithTx(ctx, func(tx *sql.Tx) error {
		del := "DELETE FROM " + s.table(ruleTable) + " WHERE " + s.db.Dialect.QuoteIdent("app_id") + " = ?"
		if _, err := tx.ExecContext(ctx, del, appID); err != nil {
			return fmt.Errorf("access/mysql: clear sampling rules of app %d: %w", appID, err)
		}
		if len(rules) == 0 {
			return nil
		}
		args := make([]any, 0, len(rules)*len(ruleColumns))
		for _, r := range rules {
			args = append(args,
				r.ID, appID, r.Service, r.Priority,
				uint8(r.LevelMin), uint8(r.LevelMax), uint8(r.Action),
				nullableRatio(r.RatioPPM), boolToTiny(r.Enabled),
				r.CreatedUS, r.UpdatedUS,
			)
		}
		query := s.db.Dialect.InsertSQL(ruleTable, ruleColumns, len(rules), sqldb.InsertPlain)
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			if s.db.Dialect.IsDuplicateKey(err) {
				return fmt.Errorf("%w: sampling rule id or (service, priority) already exists in application %d", domain.ErrConflict, appID)
			}
			return fmt.Errorf("access/mysql: insert %d sampling rules of app %d: %w", len(rules), appID, err)
		}
		return nil
	})
}
