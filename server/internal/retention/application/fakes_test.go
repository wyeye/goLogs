package application

import (
	"context"
	"sort"
	"strconv"
	"sync"

	"github.com/wyeye/goLogs/server/internal/retention/domain"
)

// fakePolicyRepo is an in-memory domain.RetentionPolicyRepository.
type fakePolicyRepo struct {
	mu        sync.Mutex
	rows      map[string]domain.RetentionPolicy
	nextID    int64
	nowUS     int64
	listCalls int
	upserts   int
	replaces  int
	errList   error
	errWrite  error
}

func newFakePolicyRepo() *fakePolicyRepo {
	return &fakePolicyRepo{rows: make(map[string]domain.RetentionPolicy), nextID: 100, nowUS: 1_000_000}
}

func policyKey(appID int64, service string) string {
	return service + "\x00" + strconv.FormatInt(appID, 10)
}

func (f *fakePolicyRepo) List(_ context.Context) ([]domain.RetentionPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	if f.errList != nil {
		return nil, f.errList
	}
	out := make([]domain.RetentionPolicy, 0, len(f.rows))
	for _, p := range f.rows {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].AppID != out[j].AppID {
			return out[i].AppID < out[j].AppID
		}
		return out[i].Service < out[j].Service
	})
	return out, nil
}

func (f *fakePolicyRepo) Upsert(_ context.Context, p domain.RetentionPolicy) (domain.RetentionPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	if f.errWrite != nil {
		return domain.RetentionPolicy{}, f.errWrite
	}
	f.nowUS++
	key := policyKey(p.AppID, p.Service)
	if old, ok := f.rows[key]; ok {
		p.ID = old.ID
		p.CreatedUS = old.CreatedUS
	} else {
		f.nextID++
		p.ID = f.nextID
		p.CreatedUS = f.nowUS
	}
	p.UpdatedUS = f.nowUS
	f.rows[key] = p
	return p, nil
}

func (f *fakePolicyRepo) Replace(_ context.Context, ps []domain.RetentionPolicy) ([]domain.RetentionPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replaces++
	if f.errWrite != nil {
		return nil, f.errWrite
	}
	f.nowUS++
	next := make(map[string]domain.RetentionPolicy, len(ps))
	for _, p := range ps {
		key := policyKey(p.AppID, p.Service)
		if old, ok := f.rows[key]; ok {
			p.ID = old.ID
			p.CreatedUS = old.CreatedUS
		} else {
			f.nextID++
			p.ID = f.nextID
			p.CreatedUS = f.nowUS
		}
		p.UpdatedUS = f.nowUS
		next[key] = p
	}
	f.rows = next
	out := make([]domain.RetentionPolicy, 0, len(next))
	for _, p := range next {
		out = append(out, p)
	}
	return out, nil
}

func (f *fakePolicyRepo) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.rows)
}

func (f *fakePolicyRepo) listCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.listCalls
}

func (f *fakePolicyRepo) get(appID int64, service string) (domain.RetentionPolicy, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.rows[policyKey(appID, service)]
	return p, ok
}

// fakePolicyResolver resolves a fixed policy (or error) and counts calls.
type fakePolicyResolver struct {
	mu     sync.Mutex
	policy domain.RetentionPolicy
	err    error
	calls  int
	last   [2]string
}

func newFakePolicyResolver() *fakePolicyResolver {
	return &fakePolicyResolver{policy: domain.DefaultPolicy()}
}

func (f *fakePolicyResolver) Resolve(_ context.Context, appID int64, service string) (domain.RetentionPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.last = [2]string{strconv.FormatInt(appID, 10), service}
	if f.err != nil {
		return domain.DefaultPolicy(), f.err
	}
	return f.policy, nil
}

func (f *fakePolicyResolver) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *fakePolicyResolver) set(p domain.RetentionPolicy) {
	f.mu.Lock()
	f.policy = p
	f.mu.Unlock()
}

func (f *fakePolicyResolver) setErr(err error) {
	f.mu.Lock()
	f.err = err
	f.mu.Unlock()
}
