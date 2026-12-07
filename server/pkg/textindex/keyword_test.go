package textindex

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseKeywordsCanonicalForms(t *testing.T) {
	tests := []struct {
		name  string
		q     string
		canon string
	}{
		{"single word", "timeout", "timeout"},
		{"two words", "  Timeout   Order  ", "timeout order"},
		{"word split by punctuation", "Order-ID", "order id"},
		{"phrase", `"query timed out"`, `"query timed out"`},
		{"phrase normalized", `"Query  TIMED-OUT"`, `"query timed out"`},
		{"negative word", "timeout -order", "timeout -order"},
		{"negative phrase", `timeout -"order failed"`, `timeout -"order failed"`},
		{"contains", "contains:Foo", `contains:"foo"`},
		{"contains quoted", `contains:"Foo Bar"`, `contains:"foo bar"`},
		{"contains case-insensitive prefix", `Contains:x1`, `contains:"x1"`},
		{"negative contains", `-contains:"foo bar" timeout`, `-contains:"foo bar" timeout`},
		{"cjk", "订单查询", "订单 单查 查询"},
		{"mixed", `订单 "order id" -cancel contains:"timed out"`, `订单 "order id" -cancel contains:"timed out"`},
		{"junk words ignored", "timeout *** !!! -???", "timeout"},
		{"tab separators", "a\tb\nc", "a b c"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q, err := ParseKeywords(tc.q)
			require.NoError(t, err)
			require.Equal(t, tc.canon, q.String())
		})
	}
}

func TestParseKeywordsErrors(t *testing.T) {
	tests := []struct {
		name string
		q    string
		want error
	}{
		{"empty", "", ErrEmptyQuery},
		{"spaces", "   ", ErrEmptyQuery},
		{"punctuation only", "*** !!!", ErrEmptyQuery},
		{"dash only", "-", ErrEmptyQuery},
		{"empty phrase", `""`, ErrEmptyQuery},
		{"unterminated quote", `"foo`, ErrUnbalancedQuote},
		{"unterminated phrase with word", `timeout "bar`, ErrUnbalancedQuote},
		{"quote inside bare word", `foo"bar"`, ErrUnbalancedQuote},
		{"junk after quote", `"foo"bar`, ErrMalformedQuery},
		{"only negative", "-foo", ErrNoPositiveTerm},
		{"only negative phrase", `-"foo bar"`, ErrNoPositiveTerm},
		{"only negative contains", "-contains:foo", ErrNoPositiveTerm},
		{"negative and punct", "-foo ***", ErrNoPositiveTerm},
		{"contains too short", "contains:a", ErrContainsTooShort},
		{"contains empty", "contains:", ErrMalformedQuery},
		{"contains quoted too short", `contains:"x"`, ErrContainsTooShort},
		{"contains one rune cjk", "contains:订", ErrContainsTooShort},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseKeywords(tc.q)
			require.Error(t, err)
			require.True(t, errors.Is(err, tc.want), "got %v, want %v", err, tc.want)
		})
	}
}

func TestParseKeywordsTermLimit(t *testing.T) {
	words := make([]string, MaxTerms)
	for i := range words {
		words[i] = "w" + strings.Repeat("x", i)
	}
	q, err := ParseKeywords(strings.Join(words, " "))
	require.NoError(t, err)
	require.Len(t, q.PruneTokens(), MaxTerms)

	_, err = ParseKeywords(strings.Join(append(words, "overflow"), " "))
	require.ErrorIs(t, err, ErrTooManyTerms)

	// Terms that tokenize to nothing do not count.
	q, err = ParseKeywords(strings.Repeat("*** ", 40) + "real")
	require.NoError(t, err)
	require.Equal(t, "real", q.String())
}

func TestKeywordMatch(t *testing.T) {
	tests := []struct {
		name  string
		query string
		texts []string
		want  bool
	}{
		// Positive words: AND over the union of all fields.
		{"and all present", "timeout order", []string{"order timeout", "", ""}, true},
		{"and across fields", "timeout order", []string{"request timeout", "order failed", ""}, true},
		{"and missing", "timeout order", []string{"order only", "", ""}, false},
		{"case insensitive query", "TIMEOUT", []string{"Got a TimeOut", "", ""}, true},
		{"case insensitive token", "timeout", []string{"Got a TimeOut", "", ""}, true},
		{"word split into tokens", "order-id", []string{"order 7 id 9", "", ""}, true},
		{"word split missing token", "order-id", []string{"order 7", "", ""}, false},
		{"cjk", "订单查询", []string{"创建订单查询接口", "", ""}, true},
		{"cjk missing", "订单查询", []string{"创建订单接口", "", ""}, false},
		{"error field only", "timeout", []string{"create failed", "sql.Timeout", ""}, true},
		{"error message field", "timed", []string{"create failed", "", "query TIMED out"}, true},

		// Phrases: consecutive, in order, within one field.
		{"phrase adjacent", `"query timed out"`, []string{"a query timed out b", "", ""}, true},
		{"phrase reordered", `"timed query out"`, []string{"query timed out", "", ""}, false},
		{"phrase not adjacent", `"query timed out"`, []string{"query was timed out", "", ""}, false},
		{"phrase split across fields", `"query timed out"`, []string{"query timed", "out", ""}, false},
		{"phrase punctuation between", `"query timed out"`, []string{"query timed-out", "", ""}, true},
		{"phrase cjk", `"订单查询"`, []string{"创建订单查询接口", "", ""}, true},
		{"single token phrase", `"timeout"`, []string{"a timeout", "", ""}, true},

		// Negatives.
		{"negative absent", "timeout -debug", []string{"timeout ok", "", ""}, true},
		{"negative present", "timeout -debug", []string{"debug timeout", "", ""}, false},
		{"negative across fields", "timeout -debug", []string{"timeout", "DEBUG", ""}, false},
		{"negative phrase absent", `timeout -"order failed"`, []string{"timeout order ok", "", ""}, true},
		{"negative phrase present", `timeout -"order failed"`, []string{"timeout order failed", "", ""}, false},

		// contains: raw case-insensitive substrings.
		{"contains basic", "contains:TimeOut", []string{"request TIMEOUT occurred", "", ""}, true},
		{"contains substring not token", "contains:imeou", []string{"request timeout", "", ""}, true},
		{"contains with punctuation", `contains:"timed out"`, []string{"query timed out, eh", "", ""}, true},
		{"contains across fields", "contains:sql", []string{"failed", "java.sql.SQLException", ""}, true},
		{"contains missing", "contains:mysql", []string{"postgres error", "", ""}, false},
		{"negative contains absent", "timeout -contains:debug", []string{"timeout here", "", ""}, true},
		{"negative contains present", "timeout -contains:debug", []string{"debug timeout", "", ""}, false},
		{"contains plus word", "contains:timed timeout", []string{"it timed out: timeout", "", ""}, true},
		{"contains plus phrase", `contains:sql "query timed out"`, []string{"sql: query timed out", "", ""}, true},

		// Combination.
		{"everything", `订单 "order failed" -cancel contains:timeout`, []string{"订单 order failed after timeout", "", ""}, true},
		{"everything negative", `订单 "order failed" -cancel contains:timeout`, []string{"订单 order failed after timeout, cancel", "", ""}, false},

		// Overlapping phrase prefix (KMP correctness).
		{"phrase overlapping prefix", `"a a b"`, []string{"a a a b", "", ""}, true},
		{"phrase overlapping miss", `"a a b"`, []string{"a a c a b", "", ""}, false},
		{"neg phrase overlapping", `x -"a a b"`, []string{"x a a a b", "", ""}, false},
		// Long word (>64 runes) truncation consistency.
		{"long token truncated", strings.Repeat("a", 64), []string{strings.Repeat("A", 80), "", ""}, true},

		// No texts.
		{"no texts", "timeout", nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			q, err := ParseKeywords(tc.query)
			require.NoError(t, err)
			require.Equal(t, tc.want, q.Match(tc.texts...))
			if len(tc.texts) > 0 {
				bs := make([][]byte, len(tc.texts))
				for i, s := range tc.texts {
					bs[i] = []byte(s)
				}
				require.Equal(t, tc.want, q.MatchBytes(bs...))
			} else {
				require.Equal(t, tc.want, q.MatchBytes())
			}
		})
	}
}

func TestKeywordMatchZeroAllocs(t *testing.T) {
	q, err := ParseKeywords(`timeout "order failed" -debug contains:sql`)
	require.NoError(t, err)
	msg := "sql error: order failed after timeout in checkout"
	errType := "SQLTimeoutException"
	errMsg := "query timed out"
	msgB, errTypeB, errMsgB := []byte(msg), []byte(errType), []byte(errMsg)

	allocsStr := testing.AllocsPerRun(50, func() {
		if !q.Match(msg, errType, errMsg) {
			t.Fatal("expected match")
		}
	})
	require.Equal(t, 0.0, allocsStr, "Match must not allocate on ASCII hot path")

	allocsBytes := testing.AllocsPerRun(50, func() {
		if !q.MatchBytes(msgB, errTypeB, errMsgB) {
			t.Fatal("expected match")
		}
	})
	require.Equal(t, 0.0, allocsBytes, "MatchBytes must not allocate on ASCII hot path")
}

func TestKeywordMatchNil(t *testing.T) {
	var q *KeywordQuery
	require.False(t, q.Match("anything"))
	require.Nil(t, q.PruneTokens())
	require.False(t, q.HasContains())
	require.Nil(t, q.LikeTerms())
	require.Equal(t, "", q.String())
}

func TestPruneTokens(t *testing.T) {
	q, err := ParseKeywords(`order "order id" -secret contains:needle 查询`)
	require.NoError(t, err)
	got := q.PruneTokens()
	want := [][]byte{[]byte("order"), []byte("查询"), []byte("id")}
	require.Equal(t, want, got)

	q, err = ParseKeywords("contains:only")
	require.NoError(t, err)
	require.Empty(t, q.PruneTokens())

	// Negative tokens are not used for Bloom pruning.
	q, err = ParseKeywords("timeout -order")
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("timeout")}, q.PruneTokens())
}

func TestHasContains(t *testing.T) {
	q, err := ParseKeywords("timeout")
	require.NoError(t, err)
	require.False(t, q.HasContains())

	q, err = ParseKeywords("timeout contains:foo")
	require.NoError(t, err)
	require.True(t, q.HasContains())

	q, err = ParseKeywords("timeout -contains:foo")
	require.NoError(t, err)
	require.True(t, q.HasContains())
}

func TestLikeTerms(t *testing.T) {
	q, err := ParseKeywords(`timeout "query timed out" contains:needle -skip`)
	require.NoError(t, err)
	require.Equal(t, []string{"timeout", "query", "timed", "out", "query timed out", "needle"}, q.LikeTerms())

	q, err = ParseKeywords(`"订单查询" -skip`)
	require.NoError(t, err)
	// CJK: the coarse LIKE terms are the bigram tokens (and the raw phrase).
	require.Equal(t, []string{"订单", "单查", "查询", "订单 单查 查询"}, q.LikeTerms())

	q, err = ParseKeywords(`-skip`)
	require.ErrorIs(t, err, ErrNoPositiveTerm)
}

func TestEscapeLike(t *testing.T) {
	tests := []struct{ in, want string }{
		{"", ""},
		{"plain", "plain"},
		{"50%", "50!%"},
		{"a_b", "a!_b"},
		{`a\b`, `a\b`}, // backslash is an ordinary character with ESCAPE '!'
		{"!%_", "!!!%!_"},
		{`%_\`, `!%!_\`},
	}
	for _, tc := range tests {
		require.Equal(t, tc.want, EscapeLike(tc.in), tc.in)
	}
}
