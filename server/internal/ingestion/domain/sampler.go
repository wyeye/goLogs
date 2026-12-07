package domain

import (
	"hash/fnv"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

// sampleResolution is the denominator of a SAMPLE rule ratio (parts per
// million, see SamplingRule.RatioPPM).
const sampleResolution = 1_000_000

// Sampler evaluates the application's SamplingPolicy for log records
// (docs/domain-model.md §2 "SamplingPolicy", §4 "Sampler"). It returns
// SamplingKeep or SamplingDrop.
//
// Sampling is deterministic: the decision for a SAMPLE rule is derived from a
// hash of a caller-supplied seed (the application layer seeds it with the batch
// id and the record index), so retrying a batch takes the same decisions and a
// record is either always kept or always dropped.
type Sampler struct {
	// Hash maps a seed to a value in [0,sampleResolution). It is injectable for
	// tests; nil means FNV-1a over the seed.
	Hash func(seed string) uint32
}

// Decide evaluates rules in ascending priority; the first match wins and no
// match means keep.
//
// WARN and above are never dropped, whatever a rule says (DROP or SAMPLE):
// docs/domain-model.md §2 protects error logs, and the collector is defensive
// about the invariant. A malformed SAMPLE ratio (must be 0 < ppm < 1e6) keeps
// rather than silently dropping everything.
func (s Sampler) Decide(rules []SamplingRule, service string, level kernel.Level, seed string) SamplingAction {
	for _, r := range rules {
		if !ruleMatches(r, service, level) {
			continue
		}
		if level >= kernel.LevelWarn {
			return SamplingKeep
		}
		switch r.Action {
		case SamplingDrop:
			return SamplingDrop
		case SamplingSample:
			if r.RatioPPM <= 0 || r.RatioPPM >= sampleResolution {
				return SamplingKeep
			}
			if s.rand(seed) < uint32(r.RatioPPM) {
				return SamplingKeep
			}
			return SamplingDrop
		default: // SamplingKeep and unknown actions
			return SamplingKeep
		}
	}
	return SamplingKeep
}

// ruleMatches reports whether a rule applies to the service and level. An empty
// Service matches every service; a zero LevelMax means "and above" (FATAL).
func ruleMatches(r SamplingRule, service string, level kernel.Level) bool {
	if r.Service != "" && r.Service != service {
		return false
	}
	min := r.LevelMin
	if min == 0 {
		min = kernel.LevelDebug
	}
	max := r.LevelMax
	if max == 0 || max < min {
		max = kernel.LevelFatal
	}
	return level >= min && level <= max
}

// rand returns the deterministic pseudo-random value in [0,sampleResolution)
// used by SAMPLE rules.
func (s Sampler) rand(seed string) uint32 {
	if s.Hash != nil {
		return s.Hash(seed) % sampleResolution
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(seed))
	return uint32(h.Sum64() % sampleResolution)
}
