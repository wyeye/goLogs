// Package memory holds goroutine-safe in-memory fakes of the Access ports. They
// implement the same contracts (errors, ordering, replace-all atomicity) as the
// MySQL repositories and are meant for unit tests of the application and HTTP
// layers; they are not production storage.
package memory

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/wyeye/goLogs/server/internal/access/domain"
)

// Store is an in-memory domain.ApplicationRepository and
// domain.SamplingRuleRepository.
type Store struct {
	mu    sync.Mutex
	apps  map[int64]domain.Application
	rules map[int64][]domain.SamplingRule

	findKeyCalls  int
	listRulesHits int
}

var (
	_ domain.ApplicationRepository  = (*Store)(nil)
	_ domain.SamplingRuleRepository = (*Store)(nil)
)

// New creates an empty store.
func New() *Store {
	return &Store{
		apps:  make(map[int64]domain.Application),
		rules: make(map[int64][]domain.SamplingRule),
	}
}

// FindKeyByHashCalls returns how often FindKeyByHash was invoked (for cache
// tests).
func (s *Store) FindKeyByHashCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.findKeyCalls
}

// ListByAppCalls returns how often ListByApp was invoked (for cache tests).
func (s *Store) ListByAppCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listRulesHits
}

// Create implements domain.ApplicationRepository.
func (s *Store) Create(_ context.Context, app domain.Application) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.apps[app.ID]; ok {
		return fmt.Errorf("%w: application id %d already exists", domain.ErrConflict, app.ID)
	}
	for _, other := range s.apps {
		if other.Name == app.Name {
			return fmt.Errorf("%w: application name %q already exists", domain.ErrConflict, app.Name)
		}
	}
	s.apps[app.ID] = copyApp(app)
	return nil
}

// GetByID implements domain.ApplicationRepository.
func (s *Store) GetByID(_ context.Context, id int64) (domain.Application, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[id]
	if !ok {
		return domain.Application{}, fmt.Errorf("%w: application %d", domain.ErrNotFound, id)
	}
	return copyApp(app), nil
}

// GetByName implements domain.ApplicationRepository.
func (s *Store) GetByName(_ context.Context, name string) (domain.Application, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, app := range s.apps {
		if app.Name == name {
			return copyApp(app), nil
		}
	}
	return domain.Application{}, fmt.Errorf("%w: application %q", domain.ErrNotFound, name)
}

// List implements domain.ApplicationRepository.
func (s *Store) List(_ context.Context, opts domain.ListOptions) ([]domain.Application, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]int64, 0, len(s.apps))
	for id := range s.apps {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	start := opts.Offset
	if start < 0 {
		start = 0
	}
	if start > len(ids) {
		start = len(ids)
	}
	end := len(ids)
	if opts.Limit > 0 && start+opts.Limit < end {
		end = start + opts.Limit
	}
	out := make([]domain.Application, 0, end-start)
	for _, id := range ids[start:end] {
		out = append(out, copyApp(s.apps[id]))
	}
	return out, nil
}

// Update implements domain.ApplicationRepository. It overwrites the stored row
// unconditionally; use UpdateIfUnchanged for read-modify-write cycles.
func (s *Store) Update(_ context.Context, app domain.Application) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.apps[app.ID]; !ok {
		return fmt.Errorf("%w: application %d", domain.ErrNotFound, app.ID)
	}
	return s.updateLocked(app)
}

// UpdateIfUnchanged implements domain.ApplicationRepository: the update only
// lands when the stored updated_us still equals expectedUpdatedUS.
func (s *Store) UpdateIfUnchanged(_ context.Context, app domain.Application, expectedUpdatedUS int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.apps[app.ID]
	if !ok {
		return fmt.Errorf("%w: application %d", domain.ErrNotFound, app.ID)
	}
	if cur.UpdatedUS != expectedUpdatedUS {
		return fmt.Errorf("%w: application %d was modified concurrently (updated_us %d, expected %d)",
			domain.ErrConflict, app.ID, cur.UpdatedUS, expectedUpdatedUS)
	}
	return s.updateLocked(app)
}

// updateLocked applies the mutable fields of app to the stored row. Callers must
// hold s.mu and have checked that the row exists.
func (s *Store) updateLocked(app domain.Application) error {
	for id, other := range s.apps {
		if id != app.ID && other.Name == app.Name {
			return fmt.Errorf("%w: application name %q already exists", domain.ErrConflict, app.Name)
		}
	}
	cur := s.apps[app.ID]
	cur.Name = app.Name
	cur.Description = app.Description
	cur.Status = app.Status
	cur.QuotaDailyBytes = copyInt64(app.QuotaDailyBytes)
	cur.RateLimitBps = copyInt64(app.RateLimitBps)
	cur.UpdatedUS = app.UpdatedUS
	s.apps[app.ID] = cur
	return nil
}

// AddKey implements domain.ApplicationRepository. The active-key cap is checked
// while holding the store mutex, so concurrent issuers cannot exceed it.
func (s *Store) AddKey(_ context.Context, appID int64, key domain.ApiKey) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return fmt.Errorf("%w: application %d", domain.ErrNotFound, appID)
	}
	for _, other := range s.apps {
		for _, k := range other.Keys {
			if k.ID == key.ID {
				return fmt.Errorf("%w: api key id %d already exists", domain.ErrConflict, key.ID)
			}
			if k.Hash == key.Hash {
				return fmt.Errorf("%w: api key hash already exists", domain.ErrConflict)
			}
		}
	}
	if app.ActiveKeyCount(key.CreatedUS) >= domain.MaxActiveKeys {
		return domain.ErrTooManyKeys
	}
	key.AppID = appID
	app.Keys = append(app.Keys, copyKey(key))
	s.apps[appID] = app
	return nil
}

// RevokeKey implements domain.ApplicationRepository.
func (s *Store) RevokeKey(_ context.Context, appID, keyID, nowUS int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	app, ok := s.apps[appID]
	if !ok {
		return fmt.Errorf("%w: application %d", domain.ErrNotFound, appID)
	}
	for i := range app.Keys {
		if app.Keys[i].ID != keyID {
			continue
		}
		if app.Keys[i].Status == domain.KeyRevoked {
			return fmt.Errorf("%w: key %d", domain.ErrKeyRevoked, keyID)
		}
		revoked := nowUS
		app.Keys[i].Status = domain.KeyRevoked
		app.Keys[i].RevokedUS = &revoked
		app.UpdatedUS = nowUS
		s.apps[appID] = app
		return nil
	}
	return fmt.Errorf("%w: key %d", domain.ErrKeyNotFound, keyID)
}

// FindKeyByHash implements domain.ApplicationRepository. The returned
// application carries no keys.
func (s *Store) FindKeyByHash(_ context.Context, hash string) (domain.ApiKey, domain.Application, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.findKeyCalls++
	for _, app := range s.apps {
		for _, k := range app.Keys {
			if k.Hash == hash {
				app.Keys = nil
				return copyKey(k), copyApp(app), nil
			}
		}
	}
	return domain.ApiKey{}, domain.Application{}, fmt.Errorf("%w: api key", domain.ErrNotFound)
}

// TouchKeys implements domain.ApplicationRepository. It raises last_used_us of
// the given keys to the supplied time and silently ignores unknown key ids.
func (s *Store) TouchKeys(_ context.Context, lastUsedUS map[int64]int64) error {
	if len(lastUsedUS) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for appID, app := range s.apps {
		changed := false
		for i := range app.Keys {
			at, ok := lastUsedUS[app.Keys[i].ID]
			if !ok {
				continue
			}
			if app.Keys[i].LastUsedUS != nil && *app.Keys[i].LastUsedUS >= at {
				continue
			}
			v := at
			app.Keys[i].LastUsedUS = &v
			changed = true
		}
		if changed {
			s.apps[appID] = app
		}
	}
	return nil
}

// ListByApp implements domain.SamplingRuleRepository.
func (s *Store) ListByApp(_ context.Context, appID int64) ([]domain.SamplingRule, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listRulesHits++
	rows := copyRules(s.rules[appID])
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Priority != rows[j].Priority {
			return rows[i].Priority < rows[j].Priority
		}
		return rows[i].Service < rows[j].Service
	})
	return rows, nil
}

// ReplaceAll implements domain.SamplingRuleRepository.
func (s *Store) ReplaceAll(_ context.Context, appID int64, rules []domain.SamplingRule) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	next := copyRules(rules)
	for i := range next {
		next[i].AppID = appID
	}
	s.rules[appID] = next
	return nil
}

func copyApp(app domain.Application) domain.Application {
	out := app
	out.QuotaDailyBytes = copyInt64(app.QuotaDailyBytes)
	out.RateLimitBps = copyInt64(app.RateLimitBps)
	out.Keys = make([]domain.ApiKey, len(app.Keys))
	for i, k := range app.Keys {
		out.Keys[i] = copyKey(k)
	}
	return out
}

func copyKey(k domain.ApiKey) domain.ApiKey {
	k.ExpiresUS = copyInt64(k.ExpiresUS)
	k.RevokedUS = copyInt64(k.RevokedUS)
	k.LastUsedUS = copyInt64(k.LastUsedUS)
	return k
}

func copyRules(rules []domain.SamplingRule) []domain.SamplingRule {
	out := make([]domain.SamplingRule, len(rules))
	for i, r := range rules {
		if r.RatioPPM != nil {
			v := *r.RatioPPM
			r.RatioPPM = &v
		}
		out[i] = r
	}
	return out
}

func copyInt64(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
