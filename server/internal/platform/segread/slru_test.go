package segread

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestSLRUPromotion pins the 2Q behaviour: a new entry enters probation, a second
// access promotes it to protected, and re-putting it keeps its segment.
func TestSLRUPromotion(t *testing.T) {
	c := NewSLRU[int](100, 0)
	c.Put("a", 1, 10)
	require.Equal(t, 1, c.ProbationLen())
	require.Zero(t, c.ProtectedLen())

	v, ok := c.Get("a")
	require.True(t, ok)
	require.Equal(t, 1, v)
	require.Zero(t, c.ProbationLen(), "the second access promotes the entry")
	require.Equal(t, 1, c.ProtectedLen())

	c.Put("a", 2, 10) // update in place: stays protected
	require.Equal(t, 1, c.ProtectedLen())
	require.Zero(t, c.ProbationLen())
	v, _ = c.Get("a")
	require.Equal(t, 2, v)
	require.Equal(t, int64(10), c.Bytes(), "an update must not double-account the size")

	hits, misses, _, promotions := c.Stats()
	require.Equal(t, int64(2), hits)
	require.Equal(t, int64(0), misses)
	require.Equal(t, int64(1), promotions)
}

// TestSLRUScanResistance is the reason the cache uses an SLRU: a one-off scan over
// thousands of segments (a trace detail) must not evict the protected hot set,
// which a plain LRU cannot guarantee.
func TestSLRUScanResistance(t *testing.T) {
	const capacity = 100
	c := NewSLRU[int](capacity, 0)
	// A hot set of 20 entries, promoted to protected by a second access.
	hot := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		key := fmt.Sprintf("hot-%02d", i)
		hot = append(hot, key)
		c.Put(key, i, 1)
		c.Get(key) // promote
	}
	require.Equal(t, len(hot), c.ProtectedLen())

	// A scan of 2400 segments (the documented 24h/50-service trace detail).
	for i := 0; i < 2400; i++ {
		c.Put(fmt.Sprintf("scan-%04d", i), i, 1)
	}
	for _, key := range hot {
		_, ok := c.Get(key)
		require.True(t, ok, "the protected hot set must survive the scan (%s evicted)", key)
	}
	require.LessOrEqual(t, c.Len(), capacity)
	require.LessOrEqual(t, c.ProtectedLen(), capacity)

	// The same workload against a plain LRU keeps only the last `capacity` scan
	// entries: this is the regression the SLRU prevents.
	lru := newPlainLRU(capacity)
	for i := 0; i < 20; i++ {
		lru.put(fmt.Sprintf("hot-%02d", i))
	}
	for i := 0; i < 2400; i++ {
		lru.put(fmt.Sprintf("scan-%04d", i))
	}
	require.False(t, lru.has("hot-00"), "a plain LRU loses the hot set to the scan")
}

// TestSLRUBounds checks the count and the byte bound, including the "the newest
// entry always stays" rule the footer cache had before.
func TestSLRUBounds(t *testing.T) {
	c := NewSLRU[int](3, 0)
	c.Put("a", 0, 1)
	c.Put("b", 0, 1)
	c.Put("c", 0, 1)
	require.Equal(t, 3, c.Len())
	c.Put("d", 0, 1)
	require.Equal(t, 3, c.Len())
	_, ok := c.Get("a")
	require.False(t, ok, "the least recently used probation entry is evicted first")

	bytes := NewSLRU[int](100, 300)
	bytes.Put("a", 0, 100)
	bytes.Put("b", 0, 100)
	bytes.Put("c", 0, 100)
	require.Equal(t, int64(300), bytes.Bytes())
	bytes.Put("d", 0, 100)
	require.Equal(t, int64(300), bytes.Bytes())
	require.Equal(t, 3, bytes.Len())

	// A single oversized entry is still kept (it is the one in use).
	huge := NewSLRU[int](10, 50)
	huge.Put("x", 0, 1000)
	require.Equal(t, 1, huge.Len())
	require.Equal(t, int64(1000), huge.Bytes())

	// Negative sizes are stored as 0 and never break the accounting.
	neg := NewSLRU[int](10, 100)
	neg.Put("y", 0, -5)
	require.Zero(t, neg.Bytes())
}

// TestSLRUProtectedEvictionFallsBack: when probation is empty, eviction takes the
// protected tail (an entry is never kept at the cost of an unbounded cache).
func TestSLRUProtectedEvictionFallsBack(t *testing.T) {
	c := NewSLRU[int](10, 0)
	c.Put("a", 0, 1)
	c.Get("a") // protected
	c.Put("b", 0, 1)
	c.Get("b") // protected
	require.Equal(t, 2, c.ProtectedLen())
	// Fill the cache to its capacity without promoting (probation churns), then
	// keep inserting: the probation tail is evicted first.
	for i := 0; i < 8; i++ {
		c.Put(fmt.Sprintf("p%d", i), 0, 1)
	}
	require.Equal(t, 10, c.Len())
	for i := 0; i < 100; i++ {
		c.Put(fmt.Sprintf("k%d", i), 0, 1)
	}
	require.Equal(t, 10, c.Len())
	_, ok := c.Get("a")
	require.True(t, ok, "probation always has a victim, so the protected set survives")

	// When probation is empty, the byte bound must still be enforced by evicting
	// the protected tail: a cache can never grow past its budget.
	b := NewSLRU[int](10, 200)
	b.Put("a", 0, 100)
	b.Get("a")
	b.Put("c", 0, 100)
	b.Get("c")
	require.Equal(t, int64(200), b.Bytes())
	b.Put("a", 0, 150) // an update that pushes the protected segment over budget
	require.LessOrEqual(t, b.Bytes(), int64(200), "the byte bound still holds")
}

// TestSLRUDeleteAndReset verifies that both keep the byte accounting consistent.
func TestSLRUDeleteAndReset(t *testing.T) {
	c := NewSLRU[int](10, 0)
	c.Put("a", 1, 100)
	c.Put("b", 2, 200)
	c.Get("a")
	require.Equal(t, int64(300), c.Bytes())
	require.True(t, c.Delete("a"))
	require.Equal(t, int64(200), c.Bytes())
	require.Equal(t, 1, c.Len())
	require.Zero(t, c.ProtectedLen(), "deleting a protected entry fixes its segment accounting")
	require.False(t, c.Delete("a"))

	c.Put("c", 3, 50)
	require.Equal(t, 2, c.DeletePrefix("b")+c.DeletePrefix("c"))
	require.Zero(t, c.Len())
	require.Zero(t, c.Bytes())
	require.Zero(t, c.ProbationLen())

	c.Put("d", 4, 10)
	c.Get("d")
	c.Get("nope")
	c.Reset()
	require.Zero(t, c.Len())
	require.Zero(t, c.Bytes())
	hits, misses, evictions, promotions := c.Stats()
	require.Zero(t, hits+misses+evictions+promotions)
}

// TestSLRUConcurrent hammers the cache from many goroutines so -race proves the
// locking and the byte accounting.
func TestSLRUConcurrent(t *testing.T) {
	c := NewSLRU[int](64, 1<<20)
	const workers = 16
	const ops = 500
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				key := fmt.Sprintf("k-%d", (i*7+w)%200)
				switch i % 5 {
				case 0, 1:
					c.Get(key)
				case 2, 3:
					c.Put(key, i, int64(10+i%50))
				default:
					c.Delete(key)
				}
				if i%97 == 0 {
					_ = c.Len()
					_ = c.Bytes()
					_, _, _, _ = c.Stats()
				}
			}
		}(w)
	}
	wg.Wait()
	require.LessOrEqual(t, c.Len(), c.Capacity())
	require.LessOrEqual(t, c.Bytes(), c.MaxBytes())
	require.Positive(t, c.Bytes(), "the cache still holds entries")
}

// TestSLRUNilAndZeroValue: a nil *SLRU behaves like an empty cache and an empty
// key is never stored.
func TestSLRUNilAndZeroValue(t *testing.T) {
	var c *SLRU[int]
	require.Zero(t, c.Len())
	require.Zero(t, c.Bytes())
	require.Zero(t, c.Capacity())
	c.Put("a", 1, 1)
	_, ok := c.Get("a")
	require.False(t, ok)
	c.Reset()
	require.Zero(t, c.DeletePrefix("a"))

	z := NewSLRU[int](10, 0)
	z.Put("", 1, 1)
	require.Zero(t, z.Len(), "an empty key is never cached")
}

// plainLRU is the replacement policy the SLRU supersedes. It exists only in the
// tests, to show the difference on the documented scan.
type plainLRU struct {
	capacity int
	keys     []string
	hits     int
	misses   int
}

func newPlainLRU(capacity int) *plainLRU { return &plainLRU{capacity: capacity} }

func (l *plainLRU) put(key string) {
	for i, k := range l.keys {
		if k == key {
			l.keys = append(l.keys[:i], l.keys[i+1:]...)
			break
		}
	}
	l.keys = append(l.keys, key)
	if len(l.keys) > l.capacity {
		l.keys = l.keys[1:]
	}
}

// get records one access like a plain LRU would (a hit moves the key to the MRU
// end).
func (l *plainLRU) get(key string) bool {
	if !l.has(key) {
		l.misses++
		return false
	}
	l.hits++
	l.put(key)
	return true
}

func (l *plainLRU) has(key string) bool {
	for _, k := range l.keys {
		if k == key {
			return true
		}
	}
	return false
}
