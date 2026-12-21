// Package memory holds in-memory fakes of Logging ports for unit tests of other packages.
package memory

import (
	"context"
	"fmt"
	"sort"
	"sync"

	"github.com/wyeye/goLogs/server/internal/logging/domain"
)

const hourUS = int64(3600) * 1_000_000

// Manifest is a goroutine-safe in-memory domain.ChunkManifestRepository.
type Manifest struct {
	mu   sync.Mutex
	rows map[string]domain.ChunkManifest
	now  func() int64
}

// NewManifest creates an empty fake; now returns the current time in µs (used for
// UpdatedUS); nil means 0.
func NewManifest(now func() int64) *Manifest {
	if now == nil {
		now = func() int64 { return 0 }
	}
	return &Manifest{rows: map[string]domain.ChunkManifest{}, now: now}
}

var _ domain.ChunkManifestRepository = (*Manifest)(nil)
var _ domain.CompactableGroupLister = (*Manifest)(nil)
var _ domain.SegmentStateLookup = (*Manifest)(nil)
var _ domain.CommittedSinceLister = (*Manifest)(nil)

func (m *Manifest) Insert(_ context.Context, c domain.ChunkManifest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.rows[c.SegmentID]; ok {
		return nil
	}
	c.State = domain.ChunkCommitted
	c.UpdatedUS = m.now()
	m.rows[c.SegmentID] = c
	return nil
}

func (m *Manifest) Get(_ context.Context, id string) (*domain.ChunkManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.rows[id]
	if !ok {
		return nil, domain.ErrNotFound
	}
	return &c, nil
}

// ExistingSegmentIDs implements domain.SegmentExistenceChecker.
func (m *Manifest) ExistingSegmentIDs(_ context.Context, ids []string) (map[string]struct{}, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, ok := m.rows[id]; ok {
			out[id] = struct{}{}
		}
	}
	return out, nil
}

// SegmentStates implements domain.SegmentStateLookup.
func (m *Manifest) SegmentStates(_ context.Context, ids []string) (map[string]domain.ChunkState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]domain.ChunkState, len(ids))
	for _, id := range ids {
		if c, ok := m.rows[id]; ok {
			out[id] = c.State
		}
	}
	return out, nil
}

func (m *Manifest) Find(_ context.Context, q domain.ManifestQuery) ([]domain.ChunkManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	svc := map[string]bool{}
	for _, s := range q.Services {
		svc[s] = true
	}
	var out []domain.ChunkManifest
	for _, c := range m.rows {
		if c.State != domain.ChunkCommitted || c.Kind != q.Kind {
			continue
		}
		if len(svc) > 0 && !svc[c.Service] {
			continue
		}
		if c.BucketStartUS < q.Range.FromUS()-hourUS-5*60*1_000_000 || c.BucketStartUS > q.Range.ToUS()+24*hourUS {
			continue
		}
		if !q.Range.Overlaps(c.MinTsUS, c.MaxTsUS) {
			continue
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].MinTsUS < out[j].MinTsUS })
	// The row limit is applied like a SQL LIMIT on the ordered result (R1-019).
	if limit := q.Limit; limit > 0 && len(out) > limit {
		out = out[:limit]
	} else if limit <= 0 && len(out) > domain.DefaultQueryLimit {
		out = out[:domain.DefaultQueryLimit]
	}
	return out, nil
}

// ListCommittedSince implements domain.CommittedSinceLister: the COMMITTED rows
// of one kind whose updated_us is greater than afterUpdatedUS, ordered by
// (updated_us, segment_id) and bounded like the sqldb statement.
func (m *Manifest) ListCommittedSince(_ context.Context, kind domain.SegmentKind, afterUpdatedUS int64, limit int) ([]domain.ChunkManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.ChunkManifest
	for _, c := range m.rows {
		if c.State != domain.ChunkCommitted || c.Kind != kind || c.UpdatedUS <= afterUpdatedUS {
			continue
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedUS != out[j].UpdatedUS {
			return out[i].UpdatedUS < out[j].UpdatedUS
		}
		return out[i].SegmentID < out[j].SegmentID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	} else if limit <= 0 && len(out) > domain.DefaultQueryLimit {
		out = out[:domain.DefaultQueryLimit]
	}
	return out, nil
}

// ListCompactableGroups implements domain.CompactableGroupLister: it returns the
// members of the eligible groups, oldest receive bucket first (R1-002).
func (m *Manifest) ListCompactableGroups(_ context.Context, q domain.CompactableGroupQuery) ([]domain.ChunkManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	type gkey struct {
		service  string
		bucketUS int64
	}
	groups := map[gkey][]domain.ChunkManifest{}
	for _, c := range m.rows {
		if c.State != domain.ChunkCommitted || c.Kind != q.Kind {
			continue
		}
		if q.OpenHours {
			// C2 early pass: only open hours (bucket >= OpenAfterUS) and only
			// level-0 members count.
			if c.BucketStartUS < q.OpenAfterUS || c.Level != 0 {
				continue
			}
		} else if c.BucketStartUS >= q.BeforeBucketUS {
			continue
		}
		if q.MaxSegmentRawBytes > 0 && c.RawBytes >= q.MaxSegmentRawBytes {
			continue
		}
		k := gkey{service: c.Service, bucketUS: c.BucketStartUS}
		groups[k] = append(groups[k], c)
	}
	keys := make([]gkey, 0, len(groups))
	for k, members := range groups {
		if q.MinGroupSize > 1 && len(members) < q.MinGroupSize {
			continue // singletons are never merged
		}
		if q.OpenHours {
			// The oldest member must be old enough (HAVING MIN(created_us) < ?).
			cutoff := q.NowUS - q.MinOldestAgeUS
			oldest := members[0].CreatedUS
			for _, m := range members[1:] {
				if m.CreatedUS < oldest {
					oldest = m.CreatedUS
				}
			}
			if oldest >= cutoff {
				continue
			}
		}
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].bucketUS != keys[j].bucketUS {
			return keys[i].bucketUS < keys[j].bucketUS
		}
		return keys[i].service < keys[j].service
	})
	if q.LimitGroups > 0 && len(keys) > q.LimitGroups {
		keys = keys[:q.LimitGroups]
	}
	var out []domain.ChunkManifest
	for _, k := range keys {
		members := groups[k]
		sort.Slice(members, func(i, j int) bool {
			if members[i].CreatedUS != members[j].CreatedUS {
				return members[i].CreatedUS < members[j].CreatedUS
			}
			return members[i].SegmentID < members[j].SegmentID
		})
		out = append(out, members...)
	}
	return out, nil
}

func (m *Manifest) ListCompactable(_ context.Context, kind domain.SegmentKind, before int64, limit int) ([]domain.ChunkManifest, error) {
	return m.list(func(c domain.ChunkManifest) bool {
		return c.State == domain.ChunkCommitted && c.Kind == kind && c.BucketStartUS < before
	}, limit), nil
}

// CommitCompaction implements domain.ChunkManifestRepository. Every source must
// still be COMMITTED (or already superseded by exactly this merge, which makes a
// replay a no-op); otherwise it returns domain.ErrSourcesChanged and inserts
// nothing (R1-026).
func (m *Manifest) CommitCompaction(_ context.Context, merged domain.ChunkManifest, sourceIDs []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range sourceIDs {
		c, ok := m.rows[id]
		if !ok {
			return fmt.Errorf("%w: source %q is missing", domain.ErrSourcesChanged, id)
		}
		switch {
		case c.State == domain.ChunkCommitted:
		case c.State == domain.ChunkCompacted && c.SupersededBy == merged.SegmentID:
			// A replay of the same merge: nothing to do.
		default:
			return fmt.Errorf("%w: source %q is in state %d", domain.ErrSourcesChanged, id, c.State)
		}
	}
	merged.State = domain.ChunkCommitted
	merged.UpdatedUS = m.now()
	if _, ok := m.rows[merged.SegmentID]; !ok {
		m.rows[merged.SegmentID] = merged
	}
	for _, id := range sourceIDs {
		if c, ok := m.rows[id]; ok && c.State == domain.ChunkCommitted {
			c.State, c.SupersededBy, c.UpdatedUS = domain.ChunkCompacted, merged.SegmentID, m.now()
			m.rows[id] = c
		}
	}
	return nil
}

func (m *Manifest) ListExpired(_ context.Context, kind domain.SegmentKind, before int64, limit int) ([]domain.ChunkManifest, error) {
	return m.list(func(c domain.ChunkManifest) bool {
		return (c.State == domain.ChunkCommitted || c.State == domain.ChunkCompacted) && c.Kind == kind && c.BucketStartUS < before
	}, limit), nil
}

// ListExpiredAfter implements the retention janitor's keyset pagination over
// the (service, bucket_start_us, created_us, segment_id) order.
func (m *Manifest) ListExpiredAfter(_ context.Context, kind domain.SegmentKind, before int64,
	afterService string, afterBucketUS, afterCreatedUS int64, afterSegmentID string, limit int) ([]domain.ChunkManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.ChunkManifest
	for _, c := range m.rows {
		if (c.State != domain.ChunkCommitted && c.State != domain.ChunkCompacted) || c.Kind != kind || c.BucketStartUS >= before {
			continue
		}
		if afterSegmentID != "" {
			if c.Service < afterService ||
				(c.Service == afterService && c.BucketStartUS < afterBucketUS) ||
				(c.Service == afterService && c.BucketStartUS == afterBucketUS && c.CreatedUS < afterCreatedUS) ||
				(c.Service == afterService && c.BucketStartUS == afterBucketUS && c.CreatedUS == afterCreatedUS && c.SegmentID <= afterSegmentID) {
				continue
			}
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		if out[i].BucketStartUS != out[j].BucketStartUS {
			return out[i].BucketStartUS < out[j].BucketStartUS
		}
		if out[i].CreatedUS != out[j].CreatedUS {
			return out[i].CreatedUS < out[j].CreatedUS
		}
		return out[i].SegmentID < out[j].SegmentID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Manifest) MarkExpired(_ context.Context, ids []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		if c, ok := m.rows[id]; ok {
			c.State, c.UpdatedUS = domain.ChunkExpired, m.now()
			m.rows[id] = c
		}
	}
	return nil
}

// ClaimExpired implements domain.ChunkManifestRepository with the same
// compare-and-swap rules as the SQL repository.
func (m *Manifest) ClaimExpired(_ context.Context, listed domain.ChunkManifest, graceCutoffUS, claimedUS int64) (domain.ExpireClaim, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.rows[listed.SegmentID]
	if !ok || listed.State != domain.ChunkCommitted && listed.State != domain.ChunkCompacted {
		return domain.ExpireClaim{}, false, nil
	}
	if c.State != listed.State || c.CreatedUS > graceCutoffUS {
		return domain.ExpireClaim{}, false, nil
	}
	if c.State == domain.ChunkCompacted && (c.UpdatedUS != listed.UpdatedUS || c.UpdatedUS > graceCutoffUS) {
		return domain.ExpireClaim{}, false, nil
	}
	c.State, c.UpdatedUS = domain.ChunkExpired, claimedUS
	m.rows[listed.SegmentID] = c
	return domain.ExpireClaim{
		SegmentID:         listed.SegmentID,
		PreviousState:     listed.State,
		PreviousUpdatedUS: listed.UpdatedUS,
		ClaimedUS:         claimedUS,
	}, true, nil
}

// RevertExpired implements domain.ChunkManifestRepository.
func (m *Manifest) RevertExpired(_ context.Context, claim domain.ExpireClaim) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c, ok := m.rows[claim.SegmentID]
	if !ok || c.State != domain.ChunkExpired || c.UpdatedUS != claim.ClaimedUS {
		return nil
	}
	c.State, c.UpdatedUS = claim.PreviousState, claim.PreviousUpdatedUS
	m.rows[claim.SegmentID] = c
	return nil
}

func (m *Manifest) ListCompactedBefore(ctx context.Context, updatedBefore int64, limit int) ([]domain.ChunkManifest, error) {
	return m.ListCompactedBeforeAfter(ctx, updatedBefore, 0, "", limit)
}

// ListCompactedBeforeAfter implements the retention janitor's keyset pagination
// over the (updated_us, segment_id) order, matching the SQL repository.
func (m *Manifest) ListCompactedBeforeAfter(_ context.Context, updatedBeforeUS, afterUpdatedUS int64, afterSegmentID string, limit int) ([]domain.ChunkManifest, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.ChunkManifest
	for _, c := range m.rows {
		if c.State != domain.ChunkCompacted || c.UpdatedUS >= updatedBeforeUS {
			continue
		}
		if afterSegmentID != "" {
			if c.UpdatedUS < afterUpdatedUS || (c.UpdatedUS == afterUpdatedUS && c.SegmentID <= afterSegmentID) {
				continue
			}
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].UpdatedUS != out[j].UpdatedUS {
			return out[i].UpdatedUS < out[j].UpdatedUS
		}
		return out[i].SegmentID < out[j].SegmentID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Manifest) list(pred func(domain.ChunkManifest) bool, limit int) []domain.ChunkManifest {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []domain.ChunkManifest
	for _, c := range m.rows {
		if pred(c) {
			out = append(out, c)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Service != out[j].Service {
			return out[i].Service < out[j].Service
		}
		if out[i].BucketStartUS != out[j].BucketStartUS {
			return out[i].BucketStartUS < out[j].BucketStartUS
		}
		if out[i].CreatedUS != out[j].CreatedUS {
			return out[i].CreatedUS < out[j].CreatedUS
		}
		return out[i].SegmentID < out[j].SegmentID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}
