package textindex

import (
	"errors"
	"math"

	"github.com/cespare/xxhash/v2"
)

// Bloom filter sizing limits.
const (
	// minBloomBits is the smallest bit array a Bloom filter may have.
	minBloomBits = 64
	// maxBloomK is the largest number of hash functions accepted.
	maxBloomK = 16
	// maxBloomBits caps the allocation a single filter may request (256 MiB).
	maxBloomBits uint64 = 1 << 31
	// bloomSeedSuffix is appended to the key for the second hash, emulating a
	// seeded xxhash64 (cespare/xxhash/v2 has no seeded API).
	bloomSeedSuffix = 0x01
)

// ErrInvalidBloomParams is returned when a serialized Bloom filter declares
// parameters this implementation rejects.
var ErrInvalidBloomParams = errors.New("textindex: invalid bloom parameters")

// Bloom is a Bloom filter with double hashing (docs/glseg.md §5).
//
// The bit array size m is always a multiple of 8 and at least 64 bits. Keys
// are hashed with xxhash64: h1 = xxh64(key), h2 = xxh64(key || 0x01) | 1, and
// bit i is set at position (h1 + i*h2) mod m.
//
// A Bloom is not safe for concurrent Add calls, but MayContain is safe to call
// concurrently once the filter is fully built (it only reads the bit array).
type Bloom struct {
	bits []byte
	m    uint64 // number of bits, multiple of 8
	k    uint32
}

// NewBloom builds an empty filter for expectedKeys keys at bitsPerKey bits per
// key. k is round(bitsPerKey*ln2) clamped to [1,16]; the bit array is rounded
// up to a multiple of 8 bits with a minimum of 64 bits.
//
// Invalid parameters are clamped instead of producing an unusable (zero-bit)
// filter: a non-positive, NaN or infinite bitsPerKey yields the minimum filter,
// and a huge key count/bits-per-key pair is capped at maxBloomBits. That keeps
// Add/MayContain free of divide-by-zero for hand-built or corrupted inputs.
func NewBloom(expectedKeys int, bitsPerKey float64) *Bloom {
	if expectedKeys < 0 {
		expectedKeys = 0
	}
	if math.IsNaN(bitsPerKey) || math.IsInf(bitsPerKey, 0) || bitsPerKey <= 0 {
		return &Bloom{bits: make([]byte, minBloomBits/8), m: minBloomBits, k: 1}
	}
	k := clampBloomK(math.Round(bitsPerKey * math.Ln2))
	wanted := float64(expectedKeys) * bitsPerKey
	m := maxBloomBits
	if !math.IsInf(wanted, 0) && wanted < float64(maxBloomBits) {
		m = roundBloomBits(uint64(math.Ceil(wanted)))
	}
	return &Bloom{bits: make([]byte, m/8), m: m, k: k}
}

// NewBloomWithParams builds an empty filter with an explicit bit-array size
// and hash count. mBits is rounded up to a multiple of 8 with a minimum of 64;
// k is clamped to [1,16]. The result is never nil and never has a zero-sized bit
// array (a huge mBits is capped before the rounding, which would otherwise
// overflow uint64).
func NewBloomWithParams(mBits uint64, k uint32) *Bloom {
	m := maxBloomBits
	if mBits < maxBloomBits {
		m = roundBloomBits(mBits)
	}
	return &Bloom{bits: make([]byte, m/8), m: m, k: clampBloomK(float64(k))}
}

// clampBloomK clamps a hash count to [1, maxBloomK]. It takes a float64 because
// NewBloom computes k from a float bits-per-key (which may be infinite or NaN).
func clampBloomK(k float64) uint32 {
	if !(k >= 1) { // also catches NaN
		return 1
	}
	if k > maxBloomK {
		return maxBloomK
	}
	return uint32(k)
}

// roundBloomBits rounds m up to a multiple of 8 bits and applies the 64-bit
// minimum.
func roundBloomBits(m uint64) uint64 {
	if m < minBloomBits {
		m = minBloomBits
	}
	if rem := m % 8; rem != 0 {
		m += 8 - rem
	}
	return m
}

// FromBytes wraps an existing bit array (typically a slice of a segment's
// bloom area) as a Bloom filter. The slice is not copied: the caller must not
// modify it afterwards.
func FromBytes(k uint32, bits []byte) (*Bloom, error) {
	if k < 1 || k > maxBloomK {
		return nil, ErrInvalidBloomParams
	}
	if len(bits) < minBloomBits/8 {
		return nil, ErrInvalidBloomParams
	}
	return &Bloom{bits: bits, m: uint64(len(bits)) * 8, k: k}, nil
}

// K returns the number of hash functions.
func (b *Bloom) K() uint32 { return b.k }

// Bits returns the bit-array size in bits (always a multiple of 8).
func (b *Bloom) Bits() uint64 { return b.m }

// Len returns the bit-array size in bytes, i.e. len(Bytes()).
func (b *Bloom) Len() int { return len(b.bits) }

// Bytes returns the serialized bit array. The returned slice aliases the
// filter's internal storage and must not be modified.
func (b *Bloom) Bytes() []byte { return b.bits }

// Add inserts key into the filter.
func (b *Bloom) Add(key []byte) {
	h1, h2 := bloomHashes(key)
	b.AddHashed(h1, h2)
}

// AddHashed inserts a key given its precomputed BloomHashes pair. It lets a
// writer that keeps only hash pairs (the streaming segment encoder of
// docs/perf-design.md §4 C2, whose key sets must stay bounded) produce exactly
// the bit array a key-by-key Add produces: a Bloom's bits do not depend on the
// insertion order.
func (b *Bloom) AddHashed(h1, h2 uint64) {
	if h2&1 == 0 {
		// bloomHashes always returns an odd h2; keep the contract for callers
		// that supply their own pair so no key can degenerate to a single bit.
		h2 |= 1
	}
	m := b.m
	for i := uint32(0); i < b.k; i++ {
		p := (h1 + uint64(i)*h2) % m
		b.bits[p>>3] |= 1 << (p & 7)
	}
}

// BloomHashes returns the double-hashing pair of key, so a caller can store the
// pair instead of the key and still insert it with AddHashed.
func BloomHashes(key []byte) (h1, h2 uint64) { return bloomHashes(key) }

// BloomHashesString is BloomHashes for a string key, without converting it to a
// []byte.
func BloomHashesString(key string) (h1, h2 uint64) { return bloomHashesString(key) }

// MayContain reports whether key may be present. False positives are possible,
// false negatives never are.
func (b *Bloom) MayContain(key []byte) bool {
	if b == nil {
		return true
	}
	h1, h2 := bloomHashes(key)
	m := b.m
	for i := uint32(0); i < b.k; i++ {
		p := (h1 + uint64(i)*h2) % m
		if b.bits[p>>3]&(1<<(p&7)) == 0 {
			return false
		}
	}
	return true
}

// bloomHashes returns the double-hashing pair for key.
func bloomHashes(key []byte) (h1, h2 uint64) {
	h1 = xxhash.Sum64(key)
	var stack [128]byte
	var buf []byte
	if len(key) < len(stack) {
		buf = append(stack[:0], key...)
	} else {
		buf = make([]byte, 0, len(key)+1)
		buf = append(buf, key...)
	}
	buf = append(buf, bloomSeedSuffix)
	h2 = xxhash.Sum64(buf) | 1 // odd, so it is coprime with any power of two m
	return h1, h2
}

// bloomHashesString is bloomHashes for a string key.
func bloomHashesString(key string) (h1, h2 uint64) {
	h1 = xxhash.Sum64String(key)
	var stack [128]byte
	var buf []byte
	if len(key) < len(stack) {
		buf = append(stack[:0], key...)
	} else {
		buf = make([]byte, 0, len(key)+1)
		buf = append(buf, key...)
	}
	buf = append(buf, bloomSeedSuffix)
	h2 = xxhash.Sum64(buf) | 1
	return h1, h2
}
