package textindex

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTokenize(t *testing.T) {
	long := strings.Repeat("a", 100)
	hangul := "안녕하세요" // 5 runes -> 4 bigrams
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{"empty", "", nil},
		{"ascii", "Hello WORLD", []string{"hello", "world"}},
		{"digits and underscore", "order_id_42", []string{"order_id_42"}},
		{"punctuation splits", "Order-ID: timeout!", []string{"order", "id", "timeout"}},
		{"hyphens and dots", "com.acme.Order.createOrder()", []string{"com", "acme", "order", "createorder"}},
		{"duplicates kept", "hi hi HI", []string{"hi", "hi", "hi"}},
		{"cjk bigrams", "订单查询", []string{"订单", "单查", "查询"}},
		{"cjk single rune", "订", []string{"订"}},
		{"cjk repeated", "订订", []string{"订订"}},
		{"hiragana bigrams", "こんにちは", []string{"こん", "んに", "にち", "ちは"}},
		{"hangul bigrams", hangul, []string{"안녕", "녕하", "하세", "세요"}},
		{"katakana bigrams", "カタカナ", []string{"カタ", "タカ", "カナ"}},
		{"mixed cjk ascii", "订单order123", []string{"订单", "order123"}},
		{"cjk underscore", "订单_id", []string{"订单", "_id"}},
		{"ascii then cjk", "abc订单", []string{"abc", "订单"}},
		{"emoji separators", "😀 hello 😀 world 😀", []string{"hello", "world"}},
		{"only punctuation", "*** --- !!!", nil},
		{"whitespace", " \t\n ", nil},
		{"very long token truncated", long, []string{strings.Repeat("a", maxTokenRunes)}},
		{"long mixed token truncated", "x" + long + "ORDER", []string{"x" + strings.Repeat("a", maxTokenRunes-1)}},
		{"fullwidth digits", "１２３", []string{"１２３"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, Tokenize(tc.in))
		})
	}
}

func TestTokenizeIntoAppends(t *testing.T) {
	dst := []string{"keep"}
	dst = TokenizeInto(dst, "订单 x")
	require.Equal(t, []string{"keep", "订单", "x"}, dst)
	require.Equal(t, []string{"a"}, Tokenize("A"))
}

func TestTokenSet(t *testing.T) {
	set := TokenSet("订单order", "订单 again", "")
	require.Equal(t, map[string]struct{}{
		"订单":    {},
		"order": {},
		"again": {},
	}, set)
	require.Empty(t, TokenSet(""))
	require.Empty(t, TokenSet("", "!!!", ""))
}

// TestTokenizerVersion guards against accidental rule changes without a
// version bump: segments store this string.
func TestTokenizerVersion(t *testing.T) {
	require.Equal(t, "v1", TokenizerVersion)
}
