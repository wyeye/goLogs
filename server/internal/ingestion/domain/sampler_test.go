package domain

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestSamplerFirstMatchWins(t *testing.T) {
	// The source returns rules sorted by ascending priority.
	rules := []SamplingRule{
		{Service: "other-svc", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelFatal, Action: SamplingKeep, Priority: 5},
		{Service: "noisy-svc", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: SamplingDrop, Priority: 10},
		{Service: "", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: SamplingDrop, Priority: 20},
	}
	s := Sampler{}
	require.Equal(t, SamplingDrop, s.Decide(rules, "noisy-svc", kernel.LevelInfo, "seed"))
	require.Equal(t, SamplingKeep, s.Decide(rules, "other-svc", kernel.LevelDebug, "seed"))
	require.Equal(t, SamplingDrop, s.Decide(rules, "quiet-svc", kernel.LevelInfo, "seed"))

	// A KEEP rule earlier in priority wins over a later DROP rule.
	rules2 := []SamplingRule{
		{Service: "svc", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: SamplingKeep, Priority: 1},
		{Service: "svc", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: SamplingDrop, Priority: 2},
	}
	require.Equal(t, SamplingKeep, s.Decide(rules2, "svc", kernel.LevelInfo, "seed"))

	// No matching rule keeps everything.
	require.Equal(t, SamplingKeep, s.Decide(nil, "svc", kernel.LevelDebug, "seed"))
	require.Equal(t, SamplingKeep, s.Decide(rules2, "svc", kernel.LevelWarn, "seed"))
}

func TestSamplerLevelRangeDefaults(t *testing.T) {
	s := Sampler{}
	all := []SamplingRule{{Service: "", LevelMin: 0, LevelMax: 0, Action: SamplingDrop, Priority: 1}}
	require.Equal(t, SamplingDrop, s.Decide(all, "svc", kernel.LevelDebug, "s"))
	require.Equal(t, SamplingDrop, s.Decide(all, "svc", kernel.LevelInfo, "s"))
	// WARN+ protected even though the rule covers all levels.
	require.Equal(t, SamplingKeep, s.Decide(all, "svc", kernel.LevelWarn, "s"))
	require.Equal(t, SamplingKeep, s.Decide(all, "svc", kernel.LevelFatal, "s"))
}

func TestSamplerWarnNeverDropped(t *testing.T) {
	drop := []SamplingRule{
		{LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelFatal, Action: SamplingDrop, Priority: 1},
	}
	sample := []SamplingRule{
		{LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelFatal, Action: SamplingSample, RatioPPM: 1, Priority: 1},
	}
	// A hash far above the ratio would drop anything below WARN.
	s := Sampler{Hash: func(string) uint32 { return 999_999 }}
	for _, lvl := range []kernel.Level{kernel.LevelWarn, kernel.LevelError, kernel.LevelFatal} {
		require.Equal(t, SamplingKeep, s.Decide(drop, "svc", lvl, "seed"), lvl.String())
		require.Equal(t, SamplingKeep, s.Decide(sample, "svc", lvl, "seed"), lvl.String())
	}
	// Below WARN the rules still apply.
	require.Equal(t, SamplingDrop, s.Decide(drop, "svc", kernel.LevelInfo, "seed"))
	require.Equal(t, SamplingDrop, s.Decide(sample, "svc", kernel.LevelInfo, "seed"))
}

func TestSamplerRatioDeterministic(t *testing.T) {
	rules := []SamplingRule{{Service: "svc", LevelMin: kernel.LevelDebug, LevelMax: kernel.LevelInfo, Action: SamplingSample, RatioPPM: 500_000, Priority: 1}}
	s := Sampler{}

	kept := 0
	const n = 10_000
	for i := 0; i < n; i++ {
		seed := fmt.Sprintf("batch-%d", i)
		got := s.Decide(rules, "svc", kernel.LevelInfo, seed)
		require.Equal(t, got, s.Decide(rules, "svc", kernel.LevelInfo, seed), "decision must be stable for the same seed")
		if got == SamplingKeep {
			kept++
		}
	}
	// FNV-1a modulo 1e6 is uniform enough for a 50% ratio.
	require.InDelta(t, n/2, kept, n/20)

	// A zero ratio keeps (defensive), 1e6 also keeps.
	require.Equal(t, SamplingKeep, s.Decide([]SamplingRule{{Action: SamplingSample, RatioPPM: 0}}, "svc", kernel.LevelInfo, "s"))
	require.Equal(t, SamplingKeep, s.Decide([]SamplingRule{{Action: SamplingSample, RatioPPM: 1_000_000}}, "svc", kernel.LevelInfo, "s"))
}

func TestSamplerInjectedHash(t *testing.T) {
	s := Sampler{Hash: func(seed string) uint32 { return 999_999 }}
	half := []SamplingRule{{Action: SamplingSample, RatioPPM: 500_000, LevelMax: kernel.LevelInfo}}
	require.Equal(t, SamplingDrop, s.Decide(half, "svc", kernel.LevelInfo, "x"))
	s = Sampler{Hash: func(seed string) uint32 { return 0 }}
	require.Equal(t, SamplingKeep, s.Decide(half, "svc", kernel.LevelInfo, "x"))

	// 1 ppm boundaries with an injected hash: keep iff hash < ratio.
	one := []SamplingRule{{Action: SamplingSample, RatioPPM: 1, LevelMax: kernel.LevelInfo}}
	require.Equal(t, SamplingKeep, Sampler{Hash: func(string) uint32 { return 0 }}.Decide(one, "svc", kernel.LevelInfo, "x"))
	require.Equal(t, SamplingDrop, Sampler{Hash: func(string) uint32 { return 1 }}.Decide(one, "svc", kernel.LevelInfo, "x"))
}
