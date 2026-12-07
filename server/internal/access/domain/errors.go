package domain

import (
	"errors"
	"fmt"
)

// Sentinel errors of the Access context. Repositories and the application layer
// return them (wrapped with %w) so that interfaces can classify failures without
// depending on storage details.
var (
	// ErrNotFound is returned when an application, API key or other resource
	// does not exist.
	ErrNotFound = errors.New("access: not found")
	// ErrConflict is returned when a unique constraint is violated: the
	// application name, the API key hash or a sampling rule priority.
	ErrConflict = errors.New("access: conflict")
	// ErrInvalid is wrapped by every input/aggregate validation error.
	ErrInvalid = errors.New("access: invalid")
)

// Application and API key validation errors. Every one of them wraps ErrInvalid,
// so errors.Is(err, ErrInvalid) classifies them as client errors.
var (
	// ErrInvalidName: the name is not 1..64 chars of [A-Za-z0-9._-].
	ErrInvalidName = fmt.Errorf("%w: application name must be 1..%d chars of [A-Za-z0-9._-]", ErrInvalid, MaxNameLen)
	// ErrInvalidDescription: the description is longer than 255 characters.
	ErrInvalidDescription = fmt.Errorf("%w: description must be at most %d characters", ErrInvalid, MaxDescriptionLen)
	// ErrInvalidStatus: the status is neither ACTIVE nor DISABLED.
	ErrInvalidStatus = fmt.Errorf("%w: status must be ACTIVE or DISABLED", ErrInvalid)
	// ErrInvalidQuota: a quota is zero or negative (nil means unlimited).
	ErrInvalidQuota = fmt.Errorf("%w: quota values must be null (unlimited) or > 0", ErrInvalid)
	// ErrTooManyKeys: the application already has the maximum number of active
	// (non-revoked, non-expired) keys.
	ErrTooManyKeys = fmt.Errorf("%w: an application may have at most %d active keys", ErrInvalid, MaxActiveKeys)
	// ErrInvalidKeyPrefix: the display prefix is empty or longer than the
	// app_key.key_prefix column.
	ErrInvalidKeyPrefix = fmt.Errorf("%w: api key prefix must be 1..%d characters", ErrInvalid, MaxKeyPrefixLen)
	// ErrInvalidKeyHash: the hash is not 64 lower-case hex characters.
	ErrInvalidKeyHash = fmt.Errorf("%w: api key hash must be %d lower-case hex characters", ErrInvalid, KeyHashHexLen)
	// ErrInvalidKeyExpiry: expires_us is not in the future.
	ErrInvalidKeyExpiry = fmt.Errorf("%w: api key expiry must be in the future", ErrInvalid)
	// ErrInvalidKeyEnv: the key environment is not 1..8 chars of [a-z0-9].
	ErrInvalidKeyEnv = fmt.Errorf("%w: key environment must be 1..%d chars of [a-z0-9]", ErrInvalid, MaxKeyEnvLen)
	// ErrKeyNotFound is returned when an API key id does not belong to the
	// application. It wraps ErrNotFound.
	ErrKeyNotFound = fmt.Errorf("%w: api key not found", ErrNotFound)
	// ErrKeyRevoked: the key was already revoked; revoked keys can never become
	// valid again.
	ErrKeyRevoked = fmt.Errorf("%w: api key is already revoked", ErrInvalid)
	// ErrKeyExpired: the key is expired.
	ErrKeyExpired = fmt.Errorf("%w: api key has expired", ErrInvalid)
)

// ErrAppDisabled is returned by authentication checks when the key itself is
// fine but its application is disabled (docs/domain-model.md §2). It is a state,
// not an input error, so it does not wrap ErrInvalid.
var ErrAppDisabled = errors.New("access: application is disabled")

// Sampling rule validation errors.
var (
	// ErrTooManyRules: an application may have at most MaxRulesPerApp rules.
	ErrTooManyRules = fmt.Errorf("%w: an application may have at most %d sampling rules", ErrInvalid, MaxRulesPerApp)
	// ErrInvalidService: the service selector is longer than 128 characters.
	ErrInvalidService = fmt.Errorf("%w: service must be at most %d characters", ErrInvalid, MaxServiceLen)
	// ErrInvalidPriority: the priority is negative or does not fit the MySQL INT
	// column of sampling_rule.priority.
	ErrInvalidPriority = fmt.Errorf("%w: priority must be in [0, %d]", ErrInvalid, MaxPriority)
	// ErrDuplicatePriority: two rules of the same service scope share a
	// priority (sampling_rule.uk_rule_prio).
	ErrDuplicatePriority = fmt.Errorf("%w: priority must be unique per service scope", ErrInvalid)
	// ErrInvalidLevelRange: a level is not one of the defined levels, or
	// level_min > level_max.
	ErrInvalidLevelRange = fmt.Errorf("%w: level_min/level_max must be valid levels with level_min <= level_max", ErrInvalid)
	// ErrInvalidAction: the action is not KEEP, DROP or SAMPLE.
	ErrInvalidAction = fmt.Errorf("%w: action must be KEEP, DROP or SAMPLE", ErrInvalid)
	// ErrInvalidRatio: SAMPLE requires 0 < ratio_ppm < 1000000.
	ErrInvalidRatio = fmt.Errorf("%w: SAMPLE requires 0 < ratio_ppm < %d", ErrInvalid, MaxRatioPPM)
	// ErrDropWarnForbidden: DROP is forbidden for any rule whose level_max is
	// WARN or above (docs/domain-model.md §2: error logs are protected).
	ErrDropWarnForbidden = fmt.Errorf("%w: WARN and above must not be dropped", ErrInvalid)
)
