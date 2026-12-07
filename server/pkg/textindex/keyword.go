package textindex

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// Keyword query limits and errors (docs/api.md §3.2).
const (
	// MaxTerms is the maximum number of terms accepted in one keyword query.
	MaxTerms = 16
	// MinContainsRunes is the minimum length (in runes) of a contains: term.
	MinContainsRunes = 2
)

var (
	// ErrEmptyQuery is returned for an empty or whitespace-only query.
	ErrEmptyQuery = errors.New("textindex: empty query")
	// ErrUnbalancedQuote is returned when a double quote is not closed (or
	// appears in the middle of a bare word).
	ErrUnbalancedQuote = errors.New("textindex: unbalanced quote")
	// ErrNoPositiveTerm is returned for a query made only of negative terms:
	// at least one positive word, phrase or contains: term is required.
	ErrNoPositiveTerm = errors.New("textindex: query has no positive term")
	// ErrTooManyTerms is returned when a query has more than MaxTerms terms.
	ErrTooManyTerms = errors.New("textindex: too many query terms")
	// ErrContainsTooShort is returned when a contains: term has fewer than
	// MinContainsRunes runes.
	ErrContainsTooShort = errors.New("textindex: contains term is too short")
	// ErrMalformedQuery is returned for structurally invalid input.
	ErrMalformedQuery = errors.New("textindex: malformed query")
)

// containsPrefix is the case-insensitive prefix of a substring term.
const containsPrefix = "contains:"

type compiledPhrase struct {
	tokens [][]byte
	lps    []int
}

// KeywordQuery is a parsed keyword filter (docs/api.md §3.2).
//
// Matching semantics: all positive tokens must occur in the union of the
// tokens of the searchable fields, every phrase must occur as consecutive
// tokens inside a single field, no negative token/phrase may occur, and every
// contains: term must be a case-insensitive substring of some field.
type KeywordQuery struct {
	tokens      []string   // positive word tokens (AND over the union)
	phrases     [][]string // positive phrases (tokens consecutive, in order, one field)
	negTokens   []string
	negPhrases  [][]string
	contains    []string // lower-cased substrings
	negContains []string
	canon       []string // canonical rendering, in input order

	// Precompiled zero-allocation matching tables populated by compile().
	posTokBytes   [][]byte
	negTokBytes   [][]byte
	posPhrases    []compiledPhrase
	negPhrasesCmp []compiledPhrase
	containsB     [][]byte
	containsASCII []bool
	negContainsB  [][]byte
	negContASCII  []bool
}

// ParseKeywords parses a keyword query expression.
//
// Accepted syntax (whitespace separated):
//
//	word            positive term; the word is tokenized, all its tokens must occur
//	"quoted phrase" positive phrase; its tokens must occur consecutively in order
//	-word           negative term (token must not occur)
//	-"phrase"       negative phrase
//	contains:foo    case-insensitive substring of a raw text field
//	contains:"a b"  quoted substring
//	-contains:foo   negative substring (extension of the documented grammar)
//
// Pure punctuation terms tokenize to nothing and are ignored; the query is an
// error if no effective term remains.
func ParseKeywords(q string) (*KeywordQuery, error) {
	kq := &KeywordQuery{}
	n := len(q)
	i := 0
	rawTerms := 0
	effective := 0

	for {
		for i < n && isQuerySpace(q[i]) {
			i++
		}
		if i >= n {
			break
		}
		rawTerms++
		if rawTerms > 64*MaxTerms { // cheap guard against pathological input
			return nil, fmt.Errorf("%w: more than %d terms", ErrTooManyTerms, MaxTerms)
		}

		negative := false
		if q[i] == '-' && i+1 < n && !isQuerySpace(q[i+1]) {
			negative = true
			i++
		}
		isContains := false
		if i+len(containsPrefix) <= n && strings.EqualFold(q[i:i+len(containsPrefix)], containsPrefix) {
			isContains = true
			i += len(containsPrefix)
		}
		if i >= n {
			return nil, fmt.Errorf("%w: dangling %q", ErrMalformedQuery, containsPrefix)
		}

		value, quoted, next, err := scanKeywordValue(q, i)
		if err != nil {
			return nil, err
		}
		i = next

		if isContains {
			text := strings.ToLower(value)
			if utf8.RuneCountInString(text) < MinContainsRunes {
				return nil, fmt.Errorf("%w: %q", ErrContainsTooShort, value)
			}
			effective++
			if negative {
				kq.negContains = append(kq.negContains, text)
			} else {
				kq.contains = append(kq.contains, text)
			}
			if negative {
				kq.canon = append(kq.canon, "-"+containsPrefix+quoteCanonical(text))
			} else {
				kq.canon = append(kq.canon, containsPrefix+quoteCanonical(text))
			}
		} else if quoted {
			toks := Tokenize(value)
			if len(toks) == 0 {
				continue // pure punctuation: no effective term
			}
			effective++
			if negative {
				kq.negPhrases = append(kq.negPhrases, toks)
				kq.canon = append(kq.canon, "-"+quoteCanonical(strings.Join(toks, " ")))
			} else {
				kq.phrases = append(kq.phrases, toks)
				kq.canon = append(kq.canon, quoteCanonical(strings.Join(toks, " ")))
			}
		} else {
			toks := Tokenize(value)
			if len(toks) == 0 {
				continue
			}
			effective++
			if negative {
				kq.negTokens = append(kq.negTokens, toks...)
				for _, t := range toks {
					kq.canon = append(kq.canon, "-"+t)
				}
			} else {
				kq.tokens = append(kq.tokens, toks...)
				for _, t := range toks {
					kq.canon = append(kq.canon, t)
				}
			}
		}
		if effective > MaxTerms {
			return nil, fmt.Errorf("%w: more than %d terms", ErrTooManyTerms, MaxTerms)
		}
	}

	if effective == 0 {
		return nil, ErrEmptyQuery
	}
	if len(kq.tokens) == 0 && len(kq.phrases) == 0 && len(kq.contains) == 0 {
		return nil, ErrNoPositiveTerm
	}
	kq.compile()
	return kq, nil
}

func (q *KeywordQuery) compile() {
	dedup := func(in []string) [][]byte {
		if len(in) == 0 {
			return nil
		}
		seen := make(map[string]struct{}, len(in))
		out := make([][]byte, 0, len(in))
		for _, s := range in {
			if _, ok := seen[s]; ok {
				continue
			}
			seen[s] = struct{}{}
			out = append(out, []byte(s))
		}
		return out
	}
	compilePhrases := func(in [][]string) []compiledPhrase {
		if len(in) == 0 {
			return nil
		}
		out := make([]compiledPhrase, 0, len(in))
		for _, ph := range in {
			if len(ph) == 0 {
				continue
			}
			toks := make([][]byte, len(ph))
			for i, t := range ph {
				toks[i] = []byte(t)
			}
			lps := make([]int, len(toks))
			for i, l := 1, 0; i < len(toks); {
				if bytes.Equal(toks[i], toks[l]) {
					l++
					lps[i] = l
					i++
				} else if l > 0 {
					l = lps[l-1]
				} else {
					lps[i] = 0
					i++
				}
			}
			out = append(out, compiledPhrase{tokens: toks, lps: lps})
		}
		return out
	}
	isASCII := func(s string) bool {
		for i := 0; i < len(s); i++ {
			if s[i] >= utf8.RuneSelf {
				return false
			}
		}
		return true
	}

	q.posTokBytes = dedup(q.tokens)
	q.negTokBytes = dedup(q.negTokens)
	q.posPhrases = compilePhrases(q.phrases)
	q.negPhrasesCmp = compilePhrases(q.negPhrases)
	if len(q.contains) > 0 {
		q.containsB = make([][]byte, len(q.contains))
		q.containsASCII = make([]bool, len(q.contains))
		for i, c := range q.contains {
			q.containsB[i] = []byte(c)
			q.containsASCII[i] = isASCII(c)
		}
	}
	if len(q.negContains) > 0 {
		q.negContainsB = make([][]byte, len(q.negContains))
		q.negContASCII = make([]bool, len(q.negContains))
		for i, c := range q.negContains {
			q.negContainsB[i] = []byte(c)
			q.negContASCII[i] = isASCII(c)
		}
	}
}

// scanKeywordValue reads one quoted or bare term starting at i and returns its
// value, whether it was quoted, and the index just past it.
func scanKeywordValue(q string, i int) (value string, quoted bool, next int, err error) {
	n := len(q)
	if q[i] == '"' {
		end := strings.IndexByte(q[i+1:], '"')
		if end < 0 {
			return "", false, 0, ErrUnbalancedQuote
		}
		value = q[i+1 : i+1+end]
		next = i + 1 + end + 1
		if next < n && !isQuerySpace(q[next]) {
			// e.g. `"ab"cd`: unsupported concatenation.
			return "", false, 0, fmt.Errorf("%w: junk after closing quote", ErrMalformedQuery)
		}
		return value, true, next, nil
	}
	start := i
	for i < n && !isQuerySpace(q[i]) {
		if q[i] == '"' {
			return "", false, 0, ErrUnbalancedQuote
		}
		i++
	}
	return q[start:i], false, i, nil
}

func isQuerySpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f'
}

// quoteCanonical renders s as a canonical double-quoted term, escaping
// backslashes and quotes so the rendering is unambiguous even though the
// parser itself does not define escape sequences.
func quoteCanonical(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '\\', '"':
			b.WriteByte('\\')
		}
		b.WriteByte(s[i])
	}
	b.WriteByte('"')
	return b.String()
}

// Match reports whether the query matches the given searchable texts. Callers
// pass the fields in order [msg, error.type, error.message]; positive tokens
// and negatives are evaluated against the union of all texts, phrases inside
// each single text, and contains: terms against any raw text.
func (q *KeywordQuery) Match(texts ...string) bool {
	if q == nil || len(texts) == 0 {
		return false
	}

	if len(q.contains) > 0 || len(q.negContains) > 0 {
		for i, sub := range q.negContains {
			if containsFoldAnyString(texts, sub, q.negContainsB[i], q.negContASCII[i]) {
				return false
			}
		}
		for i, sub := range q.contains {
			if !containsFoldAnyString(texts, sub, q.containsB[i], q.containsASCII[i]) {
				return false
			}
		}
	}

	needTokenize := len(q.posTokBytes) > 0 || len(q.negTokBytes) > 0 ||
		len(q.posPhrases) > 0 || len(q.negPhrasesCmp) > 0
	if !needTokenize {
		return true
	}

	var st keywordMatchState
	st.init(q)
	var sc TokenScanner
	for i := range texts {
		if texts[i] == "" {
			continue
		}
		sc.ResetString(texts[i])
		if done, res := st.scanField(q, &sc); done {
			return res
		}
	}
	return st.matched()
}

// MatchBytes is the []byte counterpart of Match: it evaluates the query against
// raw UTF-8 byte slices without converting them to strings or allocating.
func (q *KeywordQuery) MatchBytes(texts ...[]byte) bool {
	if q == nil || len(texts) == 0 {
		return false
	}
	if len(q.contains) > 0 || len(q.negContains) > 0 {
		for i, sub := range q.negContains {
			if containsFoldAnyBytes(texts, sub, q.negContainsB[i], q.negContASCII[i]) {
				return false
			}
		}
		for i, sub := range q.contains {
			if !containsFoldAnyBytes(texts, sub, q.containsB[i], q.containsASCII[i]) {
				return false
			}
		}
	}
	needTokenize := len(q.posTokBytes) > 0 || len(q.negTokBytes) > 0 ||
		len(q.posPhrases) > 0 || len(q.negPhrasesCmp) > 0
	if !needTokenize {
		return true
	}

	var st keywordMatchState
	st.init(q)
	var sc TokenScanner
	for i := range texts {
		if len(texts[i]) == 0 {
			continue
		}
		sc.ResetBytes(texts[i])
		if done, res := st.scanField(q, &sc); done {
			return res
		}
	}
	return st.matched()
}

type keywordMatchState struct {
	nPos          int
	posMask       uint64
	wantPosMask   uint64
	posLarge      []bool
	posRemaining  int
	posPhMask     uint32
	wantPosPhMask uint32
	hasNeg        bool
	posPhState    [MaxTerms]int
	negPhState    [MaxTerms]int
}

func (st *keywordMatchState) init(q *KeywordQuery) {
	st.nPos = len(q.posTokBytes)
	st.posRemaining = st.nPos
	if st.nPos <= 64 {
		if st.nPos == 64 {
			st.wantPosMask = ^uint64(0)
		} else {
			st.wantPosMask = (uint64(1) << st.nPos) - 1
		}
	} else {
		st.posLarge = make([]bool, st.nPos)
	}
	if nPosPh := len(q.posPhrases); nPosPh > 0 {
		st.wantPosPhMask = (uint32(1) << nPosPh) - 1
	}
	st.hasNeg = len(q.negTokBytes) > 0 || len(q.negPhrasesCmp) > 0
}

func (st *keywordMatchState) matched() bool {
	if st.posPhMask != st.wantPosPhMask {
		return false
	}
	if st.nPos <= 64 {
		return st.posMask == st.wantPosMask
	}
	return st.posRemaining == 0
}

func (st *keywordMatchState) scanField(q *KeywordQuery, sc *TokenScanner) (done bool, result bool) {
	for i := range q.posPhrases {
		st.posPhState[i] = 0
	}
	for i := range q.negPhrasesCmp {
		st.negPhState[i] = 0
	}

	for {
		tok, ok := sc.Next()
		if !ok {
			return false, false
		}
		for _, nt := range q.negTokBytes {
			if bytes.Equal(tok, nt) {
				return true, false
			}
		}
		for i := range q.negPhrasesCmp {
			ph := &q.negPhrasesCmp[i]
			s := st.negPhState[i]
			for s > 0 && !bytes.Equal(ph.tokens[s], tok) {
				s = ph.lps[s-1]
			}
			if bytes.Equal(ph.tokens[s], tok) {
				s++
				if s == len(ph.tokens) {
					return true, false
				}
			}
			st.negPhState[i] = s
		}

		if st.nPos <= 64 {
			if st.posMask != st.wantPosMask {
				for i, pt := range q.posTokBytes {
					bit := uint64(1) << i
					if st.posMask&bit == 0 && bytes.Equal(tok, pt) {
						st.posMask |= bit
					}
				}
			}
		} else if st.posRemaining > 0 {
			for i, pt := range q.posTokBytes {
				if !st.posLarge[i] && bytes.Equal(tok, pt) {
					st.posLarge[i] = true
					st.posRemaining--
				}
			}
		}

		if st.posPhMask != st.wantPosPhMask {
			for i := range q.posPhrases {
				bit := uint32(1) << i
				if st.posPhMask&bit != 0 {
					continue
				}
				ph := &q.posPhrases[i]
				s := st.posPhState[i]
				for s > 0 && !bytes.Equal(ph.tokens[s], tok) {
					s = ph.lps[s-1]
				}
				if bytes.Equal(ph.tokens[s], tok) {
					s++
					if s == len(ph.tokens) {
						st.posPhMask |= bit
						s = 0
					}
				}
				st.posPhState[i] = s
			}
		}

		if !st.hasNeg && st.matched() {
			return true, true
		}
	}
}

func asciiLowerByte(c byte) byte {
	if c >= 'A' && c <= 'Z' {
		return c + ('a' - 'A')
	}
	return c
}

// containsFoldString checks whether lower-cased needle occurs in s (case-insensitive).
// Pure-ASCII inputs run with zero allocations; non-ASCII falls back to strings.ToLower
// only when the ASCII scan did not already find a match.
func containsFoldString(s, needle string, needleB []byte, needleASCII bool) bool {
	if len(needleB) == 0 {
		return true
	}
	if !needleASCII {
		return strings.Contains(strings.ToLower(s), needle)
	}
	n := len(s)
	m := len(needleB)
	if n < m {
		return false
	}
	first := needleB[0]
	sawNonASCII := false
	for i := 0; i <= n-m; i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			sawNonASCII = true
			continue
		}
		if asciiLowerByte(c) != first {
			continue
		}
		matched := true
		for j := 1; j < m; j++ {
			cj := s[i+j]
			if cj >= utf8.RuneSelf {
				sawNonASCII = true
				matched = false
				break
			}
			if asciiLowerByte(cj) != needleB[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	for i := n - m + 1; !sawNonASCII && i < n; i++ {
		if s[i] >= utf8.RuneSelf {
			sawNonASCII = true
		}
	}
	if sawNonASCII {
		return strings.Contains(strings.ToLower(s), needle)
	}
	return false
}

func containsFoldBytes(b []byte, needle string, needleB []byte, needleASCII bool) bool {
	if len(needleB) == 0 {
		return true
	}
	if !needleASCII {
		return strings.Contains(strings.ToLower(string(b)), needle)
	}
	n := len(b)
	m := len(needleB)
	if n < m {
		return false
	}
	first := needleB[0]
	sawNonASCII := false
	for i := 0; i <= n-m; i++ {
		c := b[i]
		if c >= utf8.RuneSelf {
			sawNonASCII = true
			continue
		}
		if asciiLowerByte(c) != first {
			continue
		}
		matched := true
		for j := 1; j < m; j++ {
			cj := b[i+j]
			if cj >= utf8.RuneSelf {
				sawNonASCII = true
				matched = false
				break
			}
			if asciiLowerByte(cj) != needleB[j] {
				matched = false
				break
			}
		}
		if matched {
			return true
		}
	}
	for i := n - m + 1; !sawNonASCII && i < n; i++ {
		if b[i] >= utf8.RuneSelf {
			sawNonASCII = true
		}
	}
	if sawNonASCII {
		return strings.Contains(strings.ToLower(string(b)), needle)
	}
	return false
}

func containsFoldAnyString(texts []string, needle string, needleB []byte, needleASCII bool) bool {
	for _, t := range texts {
		if containsFoldString(t, needle, needleB, needleASCII) {
			return true
		}
	}
	return false
}

func containsFoldAnyBytes(texts [][]byte, needle string, needleB []byte, needleASCII bool) bool {
	for _, t := range texts {
		if containsFoldBytes(t, needle, needleB, needleASCII) {
			return true
		}
	}
	return false
}

// PruneTokens returns the tokens usable for Bloom pruning: positive word
// positive word tokens first, then phrase tokens, deduplicated. Negative terms
// and contains: terms are excluded (they are precision filters only).
func (q *KeywordQuery) PruneTokens() [][]byte {
	if q == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(q.tokens)+4*len(q.phrases))
	var out [][]byte
	add := func(tok string) {
		if _, ok := seen[tok]; ok {
			return
		}
		seen[tok] = struct{}{}
		out = append(out, []byte(tok))
	}
	for _, tok := range q.tokens {
		add(tok)
	}
	for _, ph := range q.phrases {
		for _, tok := range ph {
			add(tok)
		}
	}
	return out
}

// HasContains reports whether the query needs raw substring matching (i.e. it
// contains positive or negative contains: terms). Such queries cannot be
// pruned by the token Bloom.
func (q *KeywordQuery) HasContains() bool {
	return q != nil && (len(q.contains) > 0 || len(q.negContains) > 0)
}

// LikeTerms returns lower-case substrings suitable for a coarse SQL
// `LOWER(col) LIKE '%' || term || '%'` pre-filter. The entries are candidates:
// they must be combined with OR, which keeps the filter a superset of the
// exact matches (tokens of a positive word or phrase may occur in different
// fields or separated by punctuation, so AND-ing them would drop valid rows).
//
// Contents: tokens of positive words, tokens and text of positive phrases,
// and positive contains: texts, deduplicated in first-occurrence order.
// Negative terms are excluded.
func (q *KeywordQuery) LikeTerms() []string {
	if q == nil {
		return nil
	}
	seen := make(map[string]struct{}, len(q.tokens)+8*len(q.phrases))
	var out []string
	add := func(s string) {
		if s == "" {
			return
		}
		if _, ok := seen[s]; ok {
			return
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	for _, tok := range q.tokens {
		add(tok)
	}
	for _, ph := range q.phrases {
		for _, tok := range ph {
			add(tok)
		}
		add(strings.Join(ph, " "))
	}
	for _, sub := range q.contains {
		add(sub)
	}
	return out
}

// String returns the canonical form of the query: lower-case tokens, phrase
// terms quoted, negative terms prefixed with '-', contains: terms quoted.
func (q *KeywordQuery) String() string {
	if q == nil {
		return ""
	}
	return strings.Join(q.canon, " ")
}

// EscapeLike escapes the SQL LIKE metacharacters '!', '%' and '_' of s with
// '!' so s can be embedded in a `LIKE` pattern with an ESCAPE '!' clause.
//
// The escape character is '!', not backslash: under sql_mode
// NO_BACKSLASH_ESCAPES the literal '\\' is two characters, so `ESCAPE '\\'`
// becomes invalid. '!' is a normal character in every supported mode.
func EscapeLike(s string) string {
	if !strings.ContainsAny(s, "!%_") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '!', '%', '_':
			b.WriteByte('!')
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
