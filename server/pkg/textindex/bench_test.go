package textindex

import (
	"strings"
	"testing"
)

var benchTokens []string

func BenchmarkTokenize(b *testing.B) {
	samples := []string{
		`2025-01-01 10:00:01,234 ERROR c.a.OrderService - create order failed: order_id=10086 user="u-1" caused by java.sql.SQLTimeoutException: query timed out after 30s`,
		"创建订单失败：订单order123 查询超时，请稍后重试",
		"short",
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for _, s := range samples {
			benchTokens = TokenizeInto(benchTokens[:0], s)
		}
	}
}

func BenchmarkTokenizeLongLine(b *testing.B) {
	s := strings.Repeat("order_id=42 timeout=30ms caller=com.acme.OrderService.createOrder ", 40)
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		benchTokens = TokenizeInto(benchTokens[:0], s)
	}
}

func BenchmarkTokenScannerLongLine(b *testing.B) {
	s := strings.Repeat("order_id=42 timeout=30ms caller=com.acme.OrderService.createOrder ", 40)
	b.SetBytes(int64(len(s)))
	b.ReportAllocs()
	var count int
	var sc TokenScanner
	for i := 0; i < b.N; i++ {
		sc.ResetString(s)
		for {
			tok, ok := sc.Next()
			if !ok {
				break
			}
			count += len(tok)
		}
	}
	_ = count
}

func BenchmarkKeywordMatchMiss(b *testing.B) {
	q, err := ParseKeywords("timeout checkout")
	if err != nil {
		b.Fatal(err)
	}
	msg := []byte(`2025-01-01 10:00:01,234 INFO c.a.OrderService - create order ok: order_id=10086 user="u-1" latency=12ms status=200`)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if q.MatchBytes(msg, nil, nil) {
			b.Fatal("unexpected match")
		}
	}
}

var benchBloom *Bloom

func BenchmarkBloomAdd(b *testing.B) {
	bl := NewBloom(1000, 10)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		bl.Add(key(i))
	}
	benchBloom = bl
}

func BenchmarkBloomMayContain(b *testing.B) {
	bl := NewBloom(1000, 10)
	for i := 0; i < 1000; i++ {
		bl.Add(key(i))
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		bl.MayContain(key(i % 1000))
	}
}
