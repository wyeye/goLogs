// Package textindex implements the pieces of the log search pipeline that
// must behave identically on the write side (token Bloom in glseg segments)
// and the read side (keyword queries): the v1 tokenizer, the keyword query
// grammar and the Bloom filter used for segment pruning (docs/glseg.md §5-§6,
// docs/api.md §3.2).
//
// The package is pure Go (stdlib + github.com/cespare/xxhash/v2) so both the
// logging domain and the segment codec can depend on it.
package textindex

import (
	"unicode"
	"unicode/utf8"
)

// TokenizerVersion is the version tag stored in glseg segment metadata.
// Changing tokenization rules requires bumping it.
const TokenizerVersion = "v1"

// maxTokenRunes is the per-token length cap of tokenizer v1 (in runes).
const maxTokenRunes = 64

// Rune classes used by the tokenizer.
const (
	classNone = iota
	classCJK
	classWord
)

// isCJK reports whether r belongs to one of the CJK scripts handled by
// tokenizer v1 (Han, Hiragana, Katakana, Hangul).
func isCJK(r rune) bool {
	return unicode.In(r, unicode.Han, unicode.Hiragana, unicode.Katakana, unicode.Hangul)
}

// classifySlow classifies a non-ASCII rune and returns its lower-case form.
func classifySlow(r rune) (rune, int) {
	r = unicode.ToLower(r)
	if isCJK(r) {
		return r, classCJK
	}
	if r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) {
		return r, classWord
	}
	return r, classNone
}

// TokenScanner iterates over tokenizer v1 tokens without heap allocations.
// Allocate one on the stack (var sc TokenScanner), call ResetString or
// ResetBytes, and call Next until ok is false. The returned []byte aliases
// sc's internal buffer and is valid until the next call to Next or Reset*.
type TokenScanner struct {
	s        string
	b        []byte
	useBytes bool
	pos      int
	inCJK    bool
	prevCJK  rune
	cjkCount int
	buf      [maxTokenRunes * utf8.UTFMax]byte
}

// ResetString initializes sc to scan s.
func (sc *TokenScanner) ResetString(s string) {
	sc.s = s
	sc.b = nil
	sc.useBytes = false
	sc.pos = 0
	sc.inCJK = false
	sc.prevCJK = 0
	sc.cjkCount = 0
}

// ResetBytes initializes sc to scan b.
func (sc *TokenScanner) ResetBytes(b []byte) {
	sc.s = ""
	sc.b = b
	sc.useBytes = true
	sc.pos = 0
	sc.inCJK = false
	sc.prevCJK = 0
	sc.cjkCount = 0
}

// Next returns the next tokenizer v1 token. The returned slice aliases sc's
// internal buffer and must be copied if retained across calls.
func (sc *TokenScanner) Next() ([]byte, bool) {
	if sc.useBytes {
		return sc.nextBytes()
	}
	return sc.nextString()
}

func (sc *TokenScanner) nextString() ([]byte, bool) {
	s := sc.s
	n := len(s)
outer:
	for {
		if sc.inCJK {
			if sc.pos >= n {
				sc.inCJK = false
				if sc.cjkCount == 1 {
					k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
					return sc.buf[:k], true
				}
				return nil, false
			}
			if s[sc.pos] < utf8.RuneSelf {
				sc.inCJK = false
				if sc.cjkCount == 1 {
					k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
					return sc.buf[:k], true
				}
				continue
			}
			r0, size := utf8.DecodeRuneInString(s[sc.pos:])
			r, cls := classifySlow(r0)
			if cls == classCJK {
				sc.pos += size
				k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
				k += utf8.EncodeRune(sc.buf[k:], r)
				sc.prevCJK = r
				sc.cjkCount++
				return sc.buf[:k], true
			}
			sc.inCJK = false
			if sc.cjkCount == 1 {
				k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
				return sc.buf[:k], true
			}
			continue
		}

		// Skip separators.
		for sc.pos < n {
			c := s[sc.pos]
			if c < utf8.RuneSelf {
				if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
					break
				}
				sc.pos++
				continue
			}
			r0, size := utf8.DecodeRuneInString(s[sc.pos:])
			r, cls := classifySlow(r0)
			if cls == classNone {
				sc.pos += size
				continue
			}
			if cls == classCJK {
				sc.pos += size
				sc.inCJK = true
				sc.prevCJK = r
				sc.cjkCount = 1
				continue outer
			}
			// classWord non-ASCII: break into word loop below.
			break
		}
		if sc.pos >= n {
			return nil, false
		}

		// Maximal classWord run.
		wordLen := 0
		wordRunes := 0
		for sc.pos < n {
			c := s[sc.pos]
			if c < utf8.RuneSelf {
				var lc byte
				if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
					lc = c
				} else if c >= 'A' && c <= 'Z' {
					lc = c + ('a' - 'A')
				} else {
					break
				}
				sc.pos++
				if wordRunes < maxTokenRunes {
					sc.buf[wordLen] = lc
					wordLen++
					wordRunes++
				}
				continue
			}
			r0, size := utf8.DecodeRuneInString(s[sc.pos:])
			r, cls := classifySlow(r0)
			if cls != classWord {
				break
			}
			sc.pos += size
			if wordRunes < maxTokenRunes {
				wordLen += utf8.EncodeRune(sc.buf[wordLen:], r)
				wordRunes++
			}
		}
		if wordLen > 0 {
			return sc.buf[:wordLen], true
		}
	}
}

func (sc *TokenScanner) nextBytes() ([]byte, bool) {
	b := sc.b
	n := len(b)
outer:
	for {
		if sc.inCJK {
			if sc.pos >= n {
				sc.inCJK = false
				if sc.cjkCount == 1 {
					k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
					return sc.buf[:k], true
				}
				return nil, false
			}
			if b[sc.pos] < utf8.RuneSelf {
				sc.inCJK = false
				if sc.cjkCount == 1 {
					k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
					return sc.buf[:k], true
				}
				continue
			}
			r0, size := utf8.DecodeRune(b[sc.pos:])
			r, cls := classifySlow(r0)
			if cls == classCJK {
				sc.pos += size
				k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
				k += utf8.EncodeRune(sc.buf[k:], r)
				sc.prevCJK = r
				sc.cjkCount++
				return sc.buf[:k], true
			}
			sc.inCJK = false
			if sc.cjkCount == 1 {
				k := utf8.EncodeRune(sc.buf[:], sc.prevCJK)
				return sc.buf[:k], true
			}
			continue
		}

		for sc.pos < n {
			c := b[sc.pos]
			if c < utf8.RuneSelf {
				if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
					break
				}
				sc.pos++
				continue
			}
			r0, size := utf8.DecodeRune(b[sc.pos:])
			r, cls := classifySlow(r0)
			if cls == classNone {
				sc.pos += size
				continue
			}
			if cls == classCJK {
				sc.pos += size
				sc.inCJK = true
				sc.prevCJK = r
				sc.cjkCount = 1
				continue outer
			}
			break
		}
		if sc.pos >= n {
			return nil, false
		}

		wordLen := 0
		wordRunes := 0
		for sc.pos < n {
			c := b[sc.pos]
			if c < utf8.RuneSelf {
				var lc byte
				if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
					lc = c
				} else if c >= 'A' && c <= 'Z' {
					lc = c + ('a' - 'A')
				} else {
					break
				}
				sc.pos++
				if wordRunes < maxTokenRunes {
					sc.buf[wordLen] = lc
					wordLen++
					wordRunes++
				}
				continue
			}
			r0, size := utf8.DecodeRune(b[sc.pos:])
			r, cls := classifySlow(r0)
			if cls != classWord {
				break
			}
			sc.pos += size
			if wordRunes < maxTokenRunes {
				wordLen += utf8.EncodeRune(sc.buf[wordLen:], r)
				wordRunes++
			}
		}
		if wordLen > 0 {
			return sc.buf[:wordLen], true
		}
	}
}

// ForEachToken invokes fn for every tokenizer v1 token of s in text order
// (keeping duplicates). Returning false stops scanning early.
func ForEachToken(s string, fn func(tok []byte) bool) bool {
	var sc TokenScanner
	sc.ResetString(s)
	for {
		tok, ok := sc.Next()
		if !ok {
			return true
		}
		if !fn(tok) {
			return false
		}
	}
}

// ForEachTokenBytes is the []byte counterpart of ForEachToken.
func ForEachTokenBytes(b []byte, fn func(tok []byte) bool) bool {
	var sc TokenScanner
	sc.ResetBytes(b)
	for {
		tok, ok := sc.Next()
		if !ok {
			return true
		}
		if !fn(tok) {
			return false
		}
	}
}

// Tokenize returns the tokenizer v1 tokens of s in text order, keeping
// duplicates.
//
// Rules (docs/glseg.md §6):
//   - every rune is lower-cased with unicode.ToLower;
//   - maximal runs of Unicode letters/digits/underscore form one token
//     (truncated to 64 runes);
//   - a maximal run of CJK runes yields overlapping bigrams (a run of one
//     rune yields that single rune);
//   - runs are split at CJK/non-CJK boundaries, everything else separates
//     tokens.
func Tokenize(s string) []string { return TokenizeInto(nil, s) }

// TokenizeInto appends the tokenizer v1 tokens of s to dst and returns the
// extended slice. It lets hot paths reuse an existing backing array.
func TokenizeInto(dst []string, s string) []string {
	ForEachToken(s, func(tok []byte) bool {
		dst = append(dst, string(tok))
		return true
	})
	return dst
}

// TokenSet returns the set of distinct tokenizer v1 tokens of all texts.
// It is the token set a segment-level token Bloom is built from.
func TokenSet(texts ...string) map[string]struct{} {
	var toks []string
	for _, t := range texts {
		toks = TokenizeInto(toks, t)
	}
	set := make(map[string]struct{}, len(toks))
	for _, tok := range toks {
		set[tok] = struct{}{}
	}
	return set
}
