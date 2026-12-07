package sqldb

import (
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRewritePlaceholders(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		in    string
		want  string
		fails bool
	}{
		{
			name: "no placeholders",
			in:   "SELECT 1 FROM t",
			want: "SELECT 1 FROM t",
		},
		{
			name: "simple positional",
			in:   "SELECT * FROM t WHERE a = ? AND b = ?",
			want: "SELECT * FROM t WHERE a = $1 AND b = $2",
		},
		{
			name: "ten or more placeholders keep the position",
			in:   "INSERT INTO t VALUES (?,?,?,?,?,?,?,?,?,?,?)",
			want: "INSERT INTO t VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
		},
		{
			name: "placeholder inside a single-quoted literal is untouched",
			in:   "SELECT * FROM t WHERE a = ? AND b = 'what? ever' AND c = ?",
			want: "SELECT * FROM t WHERE a = $1 AND b = 'what? ever' AND c = $2",
		},
		{
			name: "doubled quote inside a literal",
			in:   "SELECT 'it''s ? fine', ? FROM t",
			want: "SELECT 'it''s ? fine', $1 FROM t",
		},
		{
			name: "double-quoted identifier is untouched",
			in:   `SELECT "we?ird", ? FROM "t?" WHERE x = ?`,
			want: `SELECT "we?ird", $1 FROM "t?" WHERE x = $2`,
		},
		{
			name: "doubled double quote inside an identifier",
			in:   `SELECT "a""b?", ? FROM t`,
			want: `SELECT "a""b?", $1 FROM t`,
		},
		{
			name: "line comment",
			in:   "SELECT ? -- was it a ? or not?\nFROM t WHERE b = ?",
			want: "SELECT $1 -- was it a ? or not?\nFROM t WHERE b = $2",
		},
		{
			name: "line comment at end of statement",
			in:   "SELECT ? -- no newline, ?",
			want: "SELECT $1 -- no newline, ?",
		},
		{
			name: "block comment",
			in:   "SELECT /* ? ? */ ? FROM t WHERE b = ?",
			want: "SELECT /* ? ? */ $1 FROM t WHERE b = $2",
		},
		{
			name: "nested block comment (postgres extension)",
			in:   "SELECT /* a /* b ? */ c ? */ ? FROM t",
			want: "SELECT /* a /* b ? */ c ? */ $1 FROM t",
		},
		{
			name: "escape clause",
			in:   "SELECT 1 FROM t WHERE name LIKE ? ESCAPE '!' AND x = ?",
			want: "SELECT 1 FROM t WHERE name LIKE $1 ESCAPE '!' AND x = $2",
		},
		{
			name: "operator characters are preserved",
			in:   "UPDATE t SET a = CASE WHEN a > ? THEN ? ELSE a END WHERE id = ?",
			want: "UPDATE t SET a = CASE WHEN a > $1 THEN $2 ELSE a END WHERE id = $3",
		},
		{
			name: "insert with on conflict",
			in:   "INSERT INTO t (a,b) VALUES (?,?) ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b",
			want: "INSERT INTO t (a,b) VALUES ($1,$2) ON CONFLICT (a) DO UPDATE SET b = EXCLUDED.b",
		},
		{
			name: "empty statement",
			in:   "",
			want: "",
		},
		{
			name:  "unterminated literal is an error",
			in:    "SELECT 'oops ? FROM t",
			fails: true,
		},
		{
			name:  "unterminated identifier is an error",
			in:    `SELECT "oops ? FROM t`,
			fails: true,
		},
		{
			name:  "unterminated block comment is an error",
			in:    "SELECT /* oops ? FROM t",
			fails: true,
		},
		{
			name:  "already numbered statement is rejected",
			in:    "SELECT * FROM t WHERE a = $1",
			fails: true,
		},
		{
			name:  "dollar quoting is rejected",
			in:    "SELECT $$body$$ FROM t WHERE a = ?",
			fails: true,
		},
		{
			name:  "dollar sign inside a literal is fine",
			in:    "SELECT '$1' AS x, ? FROM t",
			want:  "SELECT '$1' AS x, $1 FROM t",
			fails: false,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := RewritePlaceholders(c.in)
			if c.fails {
				require.Error(t, err, "input %q", c.in)
				require.Empty(t, got)
				return
			}
			require.NoError(t, err, "input %q", c.in)
			require.Equal(t, c.want, got)
		})
	}
}

// TestRewritePlaceholdersRoundTrip checks that every generated statement of the
// portable subset keeps its placeholder count after the rewrite.
func TestRewritePlaceholdersRoundTrip(t *testing.T) {
	t.Parallel()
	for _, d := range []Dialect{Postgres{}} {
		for _, mode := range []InsertMode{InsertPlain, InsertIgnore} {
			query := d.InsertSQL("log_hot_20250101", []string{"id", "ts_us", "message"}, 3, mode)
			out, err := RewritePlaceholders(query)
			require.NoError(t, err)
			require.Equal(t, 9, countPlaceholders(query))
			require.NotContains(t, out, "?")
			for i := 1; i <= 9; i++ {
				require.Contains(t, out, "$"+strconv.Itoa(i))
			}
		}
		upsert := d.UpsertSQL("usage_hourly", []string{"a", "b", "c"}, []string{"a"}, nil, 2)
		out, err := RewritePlaceholders(upsert)
		require.NoError(t, err)
		require.NotContains(t, out, "?")
		require.Contains(t, out, "$1")
		require.Contains(t, out, "$6")
	}
}

// FuzzRewritePlaceholders asserts the invariants every input must keep: the
// rewrite either fails or returns a statement with no "?" left, the same number
// of "$" references as there were placeholders, numbered in order.
func FuzzRewritePlaceholders(f *testing.F) {
	seeds := []string{
		"SELECT * FROM t WHERE a = ?",
		"SELECT '?' , \"?\" /* ? */ -- ?\n FROM t WHERE b = ?",
		"INSERT INTO t VALUES (?,?,?) ON CONFLICT DO NOTHING",
		"SELECT 'it''s ?' FROM \"a\"\"b\"",
		"",
		"???",
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, query string) {
		out, n, err := rewritePlaceholders(query)
		if err != nil {
			require.Empty(t, out)
			return
		}
		// Only placeholders may change: every "?" of the input became "$k", so
		// the output is as long as the input plus the digits of the numbering,
		// and it references exactly n parameters, numbered 1..n.
		digits := 0
		for i := 1; i <= n; i++ {
			ref := "$" + strconv.Itoa(i)
			require.Contains(t, out, ref)
			digits += len(strconv.Itoa(i))
		}
		// "$" may also appear inside a copied literal, so only a lower bound.
		require.GreaterOrEqual(t, strings.Count(out, "$"), n)
		require.Equal(t, len(query)+digits, len(out))
	})
}
