// Package domain (access) is the Access bounded context's pure model: the
// Application aggregate with its API keys, the per-application SamplingPolicy
// aggregate, and the repository ports through which they are persisted
// (docs/domain-model.md §2, §5).
//
// The package imports only the standard library and pkg/kernel
// (scripts/depcheck.sh enforces this). API keys are never stored in plaintext:
// the domain only ever sees the SHA-256 hash and a short display prefix.
package domain
