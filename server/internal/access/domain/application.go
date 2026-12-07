package domain

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Aggregate limits (docs/domain-model.md §2, docs/ddl/mysql/001_meta.sql).
const (
	// MaxActiveKeys is the maximum number of simultaneously valid API keys of an
	// application.
	MaxActiveKeys = 5
	// MaxNameLen is the maximum application name length.
	MaxNameLen = 64
	// MaxDescriptionLen is the maximum application description length.
	MaxDescriptionLen = 255
)

// nameRe is the accepted application name shape (docs/domain-model.md §2).
var nameRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Status is the lifecycle status of an application. The numeric values are
// stored in app.status and must not change.
type Status uint8

const (
	// StatusActive means the application's keys may authenticate.
	StatusActive Status = 1
	// StatusDisabled means no key of the application authenticates.
	StatusDisabled Status = 2
)

// String returns "ACTIVE" or "DISABLED".
func (s Status) String() string {
	switch s {
	case StatusActive:
		return "ACTIVE"
	case StatusDisabled:
		return "DISABLED"
	}
	return fmt.Sprintf("STATUS(%d)", uint8(s))
}

// Valid reports whether s is a defined status.
func (s Status) Valid() bool { return s == StatusActive || s == StatusDisabled }

// ParseStatus parses "ACTIVE"/"DISABLED" case-insensitively.
func ParseStatus(s string) (Status, bool) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "ACTIVE":
		return StatusActive, true
	case "DISABLED":
		return StatusDisabled, true
	}
	return 0, false
}

// KeyStatus is the lifecycle status of an API key. The numeric values are
// stored in app_key.status and must not change.
type KeyStatus uint8

const (
	// KeyActive is a key that can authenticate (unless expired).
	KeyActive KeyStatus = 1
	// KeyRevoked is a permanently invalidated key.
	KeyRevoked KeyStatus = 2
)

// String returns "ACTIVE" or "REVOKED".
func (s KeyStatus) String() string {
	switch s {
	case KeyActive:
		return "ACTIVE"
	case KeyRevoked:
		return "REVOKED"
	}
	return fmt.Sprintf("KEY_STATUS(%d)", uint8(s))
}

// Valid reports whether s is a defined key status.
func (s KeyStatus) Valid() bool { return s == KeyActive || s == KeyRevoked }

// ParseKeyStatus parses "ACTIVE"/"REVOKED" case-insensitively.
func ParseKeyStatus(s string) (KeyStatus, bool) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "ACTIVE":
		return KeyActive, true
	case "REVOKED":
		return KeyRevoked, true
	}
	return 0, false
}

// ApiKey is one API key of an application. Only the SHA-256 hash and a short
// display prefix are persisted; the plaintext exists only at issuance time
// (docs/domain-model.md §3, docs/architecture.md §8).
type ApiKey struct {
	// ID is the key id (snowflake).
	ID int64
	// AppID is the owning application.
	AppID int64
	// Prefix is the first 12 characters of the plaintext, for display.
	Prefix string
	// Hash is the lower-case hex SHA-256 of the plaintext.
	Hash string
	// Status is ACTIVE or REVOKED.
	Status KeyStatus
	// ExpiresUS is the optional expiry time (UTC µs, exclusive: the key is
	// invalid from ExpiresUS on).
	ExpiresUS *int64
	// CreatedUS is the issuance time (UTC µs).
	CreatedUS int64
	// RevokedUS is the revocation time (UTC µs) for revoked keys.
	RevokedUS *int64
	// LastUsedUS is an optional last-use timestamp maintained outside Access.
	LastUsedUS *int64
}

// Expired reports whether the key is expired at nowUS.
func (k ApiKey) Expired(nowUS int64) bool {
	return k.ExpiresUS != nil && *k.ExpiresUS <= nowUS
}

// Active reports whether the key is non-revoked and not expired at nowUS. It
// does not consider the status of the owning application.
func (k ApiKey) Active(nowUS int64) bool {
	return k.Status == KeyActive && !k.Expired(nowUS)
}

// Application is the Access aggregate: one onboarded system with its API keys
// and its write quotas (docs/domain-model.md §2).
//
// Invariants: the name is 1..64 chars of [A-Za-z0-9._-] and globally unique
// (enforced by the repository), at most MaxActiveKeys simultaneously valid keys
// exist, revoked keys never become valid again, expired keys never authenticate,
// a disabled application has no valid key, and quotas are nil (unlimited) or > 0.
type Application struct {
	// ID is the application id (snowflake, assigned by the application service).
	ID int64
	// Name is the unique application name.
	Name string
	// Description is a free-form description (max 255 characters).
	Description string
	// Status is ACTIVE or DISABLED.
	Status Status
	// QuotaDailyBytes is the daily write budget in bytes; nil means unlimited.
	QuotaDailyBytes *int64
	// RateLimitBps is the ingest rate limit in bytes per second; nil means unlimited.
	RateLimitBps *int64
	// Keys are the application's API keys (hashes only).
	Keys []ApiKey
	// CreatedUS is the creation time (UTC µs).
	CreatedUS int64
	// UpdatedUS is the last mutation time (UTC µs).
	UpdatedUS int64
}

// NewApplication creates and validates an aggregate. A zero status means
// StatusActive. The quota pointers are copied.
func NewApplication(id int64, name, description string, status Status, dailyBytes, rateBps *int64, nowUS int64) (Application, error) {
	if status == 0 {
		status = StatusActive
	}
	app := Application{
		ID:              id,
		Name:            name,
		Description:     description,
		Status:          status,
		QuotaDailyBytes: cloneInt64(dailyBytes),
		RateLimitBps:    cloneInt64(rateBps),
		CreatedUS:       nowUS,
		UpdatedUS:       nowUS,
	}
	if err := app.Validate(); err != nil {
		return Application{}, err
	}
	return app, nil
}

// ValidateName checks the name invariant.
func ValidateName(name string) error {
	if !nameRe.MatchString(name) {
		return ErrInvalidName
	}
	return nil
}

// ValidateQuota checks the quota invariant: nil or > 0.
func ValidateQuota(dailyBytes, rateBps *int64) error {
	if dailyBytes != nil && *dailyBytes <= 0 {
		return ErrInvalidQuota
	}
	if rateBps != nil && *rateBps <= 0 {
		return ErrInvalidQuota
	}
	return nil
}

// Validate checks the aggregate invariants that do not need a repository.
func (a *Application) Validate() error {
	if err := ValidateName(a.Name); err != nil {
		return err
	}
	if utf8.RuneCountInString(a.Description) > MaxDescriptionLen {
		return ErrInvalidDescription
	}
	if !a.Status.Valid() {
		return ErrInvalidStatus
	}
	if err := ValidateQuota(a.QuotaDailyBytes, a.RateLimitBps); err != nil {
		return err
	}
	seen := make(map[int64]struct{}, len(a.Keys))
	for _, k := range a.Keys {
		if _, ok := seen[k.ID]; ok {
			return fmt.Errorf("%w: duplicate api key id %d", ErrInvalid, k.ID)
		}
		seen[k.ID] = struct{}{}
		if !k.Status.Valid() {
			return fmt.Errorf("%w: invalid api key status %d", ErrInvalid, uint8(k.Status))
		}
	}
	return nil
}

// ActiveKeyCount returns the number of keys that are neither revoked nor expired
// at nowUS.
func (a *Application) ActiveKeyCount(nowUS int64) int {
	n := 0
	for i := range a.Keys {
		if a.Keys[i].Active(nowUS) {
			n++
		}
	}
	return n
}

// IssueKey adds a freshly generated key to the aggregate and returns it. The
// caller supplies the id, display prefix, hash and optional expiry; the plaintext
// is never known to the domain.
func (a *Application) IssueKey(nowUS, id int64, prefix, hash string, expiresUS *int64) (ApiKey, error) {
	if id <= 0 {
		return ApiKey{}, fmt.Errorf("%w: api key id must be positive", ErrInvalid)
	}
	if err := validateKeyPrefix(prefix); err != nil {
		return ApiKey{}, err
	}
	if !validKeyHash(hash) {
		return ApiKey{}, ErrInvalidKeyHash
	}
	if expiresUS != nil && *expiresUS <= nowUS {
		return ApiKey{}, ErrInvalidKeyExpiry
	}
	if a.ActiveKeyCount(nowUS) >= MaxActiveKeys {
		return ApiKey{}, ErrTooManyKeys
	}
	key := ApiKey{
		ID:        id,
		AppID:     a.ID,
		Prefix:    prefix,
		Hash:      hash,
		Status:    KeyActive,
		ExpiresUS: cloneInt64(expiresUS),
		CreatedUS: nowUS,
	}
	a.Keys = append(a.Keys, key)
	a.UpdatedUS = nowUS
	return key, nil
}

// RevokeKey permanently invalidates one of the application's keys. Revoking an
// already revoked key fails: revoked keys can never be re-activated.
func (a *Application) RevokeKey(keyID, nowUS int64) error {
	for i := range a.Keys {
		if a.Keys[i].ID != keyID {
			continue
		}
		if a.Keys[i].Status == KeyRevoked {
			return fmt.Errorf("%w: key %d", ErrKeyRevoked, keyID)
		}
		revoked := nowUS
		a.Keys[i].Status = KeyRevoked
		a.Keys[i].RevokedUS = &revoked
		a.UpdatedUS = nowUS
		return nil
	}
	return fmt.Errorf("%w: key %d", ErrKeyNotFound, keyID)
}

// SetStatus changes the application status.
func (a *Application) SetStatus(status Status, nowUS int64) error {
	if !status.Valid() {
		return ErrInvalidStatus
	}
	a.Status = status
	a.UpdatedUS = nowUS
	return nil
}

// Disable disables the application: none of its keys authenticates afterwards.
func (a *Application) Disable(nowUS int64) {
	a.Status = StatusDisabled
	a.UpdatedUS = nowUS
}

// Enable re-activates the application.
func (a *Application) Enable(nowUS int64) {
	a.Status = StatusActive
	a.UpdatedUS = nowUS
}

// ChangeQuota replaces both quota values (nil means unlimited).
func (a *Application) ChangeQuota(dailyBytes, rateBps *int64, nowUS int64) error {
	if err := ValidateQuota(dailyBytes, rateBps); err != nil {
		return err
	}
	a.QuotaDailyBytes = cloneInt64(dailyBytes)
	a.RateLimitBps = cloneInt64(rateBps)
	a.UpdatedUS = nowUS
	return nil
}

// Rename changes the (still unique) application name.
func (a *Application) Rename(name string, nowUS int64) error {
	if err := ValidateName(name); err != nil {
		return err
	}
	a.Name = name
	a.UpdatedUS = nowUS
	return nil
}

// ChangeDescription replaces the description.
func (a *Application) ChangeDescription(description string, nowUS int64) error {
	if utf8.RuneCountInString(description) > MaxDescriptionLen {
		return ErrInvalidDescription
	}
	a.Description = description
	a.UpdatedUS = nowUS
	return nil
}

// CanAuthenticate applies the authentication invariants of the aggregate to one
// of its keys: the key must belong to the application, the application must be
// active and the key must be neither revoked nor expired. It returns
// ErrAppDisabled, ErrKeyRevoked, ErrKeyExpired or ErrKeyNotFound.
func (a *Application) CanAuthenticate(key ApiKey, nowUS int64) error {
	if key.AppID != 0 && key.AppID != a.ID {
		return fmt.Errorf("%w: key %d", ErrKeyNotFound, key.ID)
	}
	if a.Status != StatusActive {
		return ErrAppDisabled
	}
	if key.Status != KeyActive {
		return fmt.Errorf("%w: key %d", ErrKeyRevoked, key.ID)
	}
	if key.Expired(nowUS) {
		return fmt.Errorf("%w: key %d", ErrKeyExpired, key.ID)
	}
	return nil
}

// cloneInt64 copies a pointer so that aggregates never share mutable state with
// their callers or storage rows.
func cloneInt64(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
