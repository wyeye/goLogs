package golog

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

// crockford is the Crockford base32 alphabet used by ULIDs.
const crockford = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"

// newBatchID returns a ULID: 26 Crockford-base32 characters encoding a 48-bit
// millisecond timestamp plus 80 random bits. It is unique enough for the
// Collector's (app, batch_id) de-duplication window and sorts by creation time.
func newBatchID() string {
	var b [16]byte
	ms := uint64(time.Now().UnixMilli())
	b[0] = byte(ms >> 40)
	b[1] = byte(ms >> 32)
	b[2] = byte(ms >> 24)
	b[3] = byte(ms >> 16)
	b[4] = byte(ms >> 8)
	b[5] = byte(ms)
	rand.Read(b[6:])
	return encodeCrockford(b)
}

// encodeCrockford encodes 16 bytes as 26 base32 characters: the 128-bit input
// is treated as a 130-bit number with two leading zero bits (the ULID layout).
func encodeCrockford(b [16]byte) string {
	bit := func(i int) byte {
		if i < 2 {
			return 0
		}
		j := i - 2
		return (b[j/8] >> (7 - uint(j%8))) & 1
	}
	var out [26]byte
	for c := 0; c < 26; c++ {
		var v byte
		for k := 0; k < 5; k++ {
			v = v<<1 | bit(c*5+k)
		}
		out[c] = crockford[v]
	}
	return string(out[:])
}

// randomNonZeroID fills n bytes from crypto/rand and guarantees the result is
// not all zero (the protocol forbids all-zero trace/span ids).
func randomNonZeroID(n int) []byte {
	for {
		b := make([]byte, n)
		if _, err := rand.Read(b); err != nil {
			// crypto/rand never fails on supported platforms; fall back to a
			// time-derived value rather than panicking in the host process.
			binary.BigEndian.PutUint64(b[n-8:], uint64(time.Now().UnixNano())|1)
			return b
		}
		zero := true
		for _, c := range b {
			if c != 0 {
				zero = false
				break
			}
		}
		if !zero {
			return b
		}
	}
}

const lowerHex = "0123456789abcdef"

// hexEncode encodes b as lowercase hexadecimal.
func hexEncode(b []byte) string {
	out := make([]byte, len(b)*2)
	for i, c := range b {
		out[i*2] = lowerHex[c>>4]
		out[i*2+1] = lowerHex[c&0x0f]
	}
	return string(out)
}
