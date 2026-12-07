package domain

import "context"

// ListOptions pages an application listing. A Limit of 0 (or less) means all
// rows; Offset is ignored when Limit is 0.
type ListOptions struct {
	// Limit is the maximum number of applications to return.
	Limit int
	// Offset skips that many applications (ordered by id).
	Offset int
}

// ApplicationRepository persists Application aggregates (docs/domain-model.md §5)
// in the app and app_key tables. Implementations return ErrNotFound when a row
// is missing and ErrConflict when a unique constraint is violated.
type ApplicationRepository interface {
	// Create inserts a new application without its keys.
	Create(ctx context.Context, app Application) error
	// GetByID returns an application and all of its keys, or ErrNotFound.
	GetByID(ctx context.Context, id int64) (Application, error)
	// GetByName returns an application and all of its keys, or ErrNotFound.
	GetByName(ctx context.Context, name string) (Application, error)
	// List returns applications ordered by id, with their keys.
	List(ctx context.Context, opts ListOptions) ([]Application, error)
	// Update persists the mutable fields of an application (name, description,
	// status, quotas and updated_us). Keys are not touched.
	//
	// Update is unconditional: it overwrites whatever row currently exists, so
	// concurrent read-modify-write cycles silently lose updates. Callers that
	// update a previously read aggregate should use UpdateIfUnchanged.
	Update(ctx context.Context, app Application) error
	// UpdateIfUnchanged persists like Update but only when the stored row's
	// updated_us still equals expectedUpdatedUS (optimistic concurrency control).
	// It returns ErrConflict (wrapped, mentioning the concurrent modification)
	// when the row changed since it was read, and ErrNotFound when it does not
	// exist. A row whose updated_us matches is a successful no-op when the new
	// values happen to equal the stored ones (MySQL then reports zero affected
	// rows); that must not be reported as a conflict.
	UpdateIfUnchanged(ctx context.Context, app Application, expectedUpdatedUS int64) error
	// AddKey inserts one key of an existing application.
	AddKey(ctx context.Context, appID int64, key ApiKey) error
	// RevokeKey marks a key REVOKED with revoked_us = nowUS. It returns
	// ErrKeyNotFound if the key does not belong to the application and
	// ErrKeyRevoked if it is already revoked.
	RevokeKey(ctx context.Context, appID, keyID, nowUS int64) error
	// FindKeyByHash returns the key with the given hash plus its application
	// (without keys), or ErrNotFound. Expired/revoked keys and disabled
	// applications are returned as-is: the caller applies the authentication
	// invariants so that it can distinguish "unknown", "expired", "revoked" and
	// "application disabled".
	FindKeyByHash(ctx context.Context, hash string) (ApiKey, Application, error)
	// TouchKeys records the last successful authentication of several keys in
	// one best-effort batch. The map holds key id -> last-use time (UTC µs); a
	// newer stored value is never lowered. Missing key ids are ignored (a key can
	// be deleted by a concurrent administrator) and an empty map is a no-op.
	TouchKeys(ctx context.Context, lastUsedUS map[int64]int64) error
}

// SamplingRuleRepository persists per-application sampling policies. It returns
// ErrNotFound only when a scope is required by the implementation; ListByApp of
// an application without rules returns an empty slice.
type SamplingRuleRepository interface {
	// ListByApp returns all rules of an application, enabled or not, ordered by
	// priority ascending.
	ListByApp(ctx context.Context, appID int64) ([]SamplingRule, error)
	// ReplaceAll atomically replaces every rule of an application. When the
	// replacement fails, the previous rules remain in place.
	ReplaceAll(ctx context.Context, appID int64, rules []SamplingRule) error
}
