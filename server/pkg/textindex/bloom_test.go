package textindex

import (
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func key(i int) []byte { return []byte(fmt.Sprintf("key-%d", i)) }

func TestBloomNoFalseNegatives(t *testing.T) {
	const n = 100_000
	b := NewBloom(n, 10)
	for i := 0; i < n; i++ {
		b.Add(key(i))
	}
	for i := 0; i < n; i++ {
		require.True(t, b.MayContain(key(i)), "false negative for key %d", i)
	}
	require.Equal(t, uint32(7), b.K())
	require.Equal(t, uint64(n*10), b.Bits())
}

func TestBloomFalsePositiveRate(t *testing.T) {
	const n = 20_000
	const probes = 50_000
	for _, bitsPerKey := range []float64{10, 14.4} {
		t.Run(fmt.Sprintf("%.1fbits", bitsPerKey), func(t *testing.T) {
			b := NewBloom(n, bitsPerKey)
			for i := 0; i < n; i++ {
				b.Add(key(i))
			}
			fp := 0
			for i := n; i < n+probes; i++ {
				if b.MayContain(key(i)) {
					fp++
				}
			}
			rate := float64(fp) / probes
			k := float64(b.K())
			m := float64(b.Bits())
			theory := math.Pow(1-math.Exp(-k*n/m), k)
			t.Logf("k=%d m=%.0f fp=%.5f theory=%.5f", b.K(), m, rate, theory)
			require.LessOrEqual(t, rate, 2*theory+0.0005,
				"false positive rate %.5f is more than 2x theory %.5f", rate, theory)
		})
	}
}

func TestBloomSerializationRoundTrip(t *testing.T) {
	b := NewBloom(1000, 10)
	for i := 0; i < 1000; i++ {
		b.Add(key(i))
	}
	raw := append([]byte(nil), b.Bytes()...)

	b2, err := FromBytes(b.K(), raw)
	require.NoError(t, err)
	require.Equal(t, b.K(), b2.K())
	require.Equal(t, b.Bits(), b2.Bits())
	require.Equal(t, b.Len(), b2.Len())
	for i := 0; i < 1000; i++ {
		require.True(t, b2.MayContain(key(i)))
	}
	for i := 0; i < 1000; i++ {
		require.True(t, b2.MayContain(key(i)))
	}
}

func TestBloomParams(t *testing.T) {
	tests := []struct {
		name       string
		expected   int
		bitsPerKey float64
		wantK      uint32
		wantBits   uint64
	}{
		{"zero keys", 0, 10, 7, 64},
		{"negative keys", -5, 10, 7, 64},
		{"small", 1, 10, 7, 64},
		{"10 bits", 1000, 10, 7, 10000},
		{"14.4 bits", 1000, 14.4, 10, 14400},
		{"rounding up to byte", 1, 10, 7, 64},
		{"bits per key 1", 100, 1, 1, 104},
		{"huge k clamped", 10, 100, maxBloomK, 1000},
		// Invalid/non-finite parameters must yield the minimum usable filter,
		// never a zero-bit one (Add/MayContain would divide by zero).
		{"zero bits per key", 100, 0, 1, 64},
		{"negative bits per key", 100, -1, 1, 64},
		{"NaN bits per key", 100, math.NaN(), 1, 64},
		{"+Inf bits per key", 100, math.Inf(1), 1, 64},
		{"-Inf bits per key", 100, math.Inf(-1), 1, 64},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBloom(tc.expected, tc.bitsPerKey)
			require.Equal(t, tc.wantK, b.K())
			require.Equal(t, tc.wantBits, b.Bits())
			require.Equal(t, int(tc.wantBits/8), b.Len())
			require.Equal(t, int(tc.wantBits/8), len(b.Bytes()))
			// Add/MayContain must never divide by zero, even for the clamped
			// minimum filter.
			b.Add(key(1))
			require.True(t, b.MayContain(key(1)))
		})
	}
}

func TestBloomWithParams(t *testing.T) {
	b := NewBloomWithParams(1000, 3)
	require.Equal(t, uint64(1000), b.Bits())
	require.Equal(t, uint32(3), b.K())

	b = NewBloomWithParams(1, 0)
	require.Equal(t, uint64(64), b.Bits())
	require.Equal(t, uint32(1), b.K())

	b = NewBloomWithParams(1, 100)
	require.Equal(t, uint32(maxBloomK), b.K())

	b = NewBloomWithParams(0, 1<<20)
	require.Equal(t, uint32(maxBloomK), b.K())
	require.Equal(t, uint64(64), b.Bits())

	b = NewBloomWithParams(maxBloomBits+1000, 5)
	require.Equal(t, maxBloomBits, b.Bits())

	// A value that would overflow the round-up must be capped before rounding.
	b = NewBloomWithParams(math.MaxUint64, 5)
	require.Equal(t, maxBloomBits, b.Bits())
	require.Equal(t, int(maxBloomBits/8), b.Len())
}

func TestBloomFromBytesInvalid(t *testing.T) {
	_, err := FromBytes(0, make([]byte, 8))
	require.ErrorIs(t, err, ErrInvalidBloomParams)
	_, err = FromBytes(maxBloomK+1, make([]byte, 8))
	require.ErrorIs(t, err, ErrInvalidBloomParams)
	_, err = FromBytes(7, nil)
	require.ErrorIs(t, err, ErrInvalidBloomParams)
	_, err = FromBytes(7, make([]byte, 7))
	require.ErrorIs(t, err, ErrInvalidBloomParams)
	_, err = FromBytes(7, make([]byte, 8))
	require.NoError(t, err)
}

func TestNilBloomMayContainEverything(t *testing.T) {
	var b *Bloom
	require.True(t, b.MayContain([]byte("anything")))
}

func TestBloomDeterministic(t *testing.T) {
	mk := func() []byte {
		b := NewBloom(100, 10)
		for i := 0; i < 100; i++ {
			b.Add(key(i))
		}
		return b.Bytes()
	}
	require.Equal(t, mk(), mk())
}
