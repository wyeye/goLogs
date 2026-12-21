package buffer

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/internal/platform/redisx"
)

// miniRedis is the tiny RESP server used by TestRedisConsumerRecoversFromNOGROUP.
// It implements just the stream/group commands the consumer issues and can
// simulate FLUSHDB/failover by marking the stream and group missing.
type miniRedis struct {
	ln net.Listener

	mu             sync.Mutex
	streamExists   bool
	groupExists    bool
	groupCreates   int
	reads          int
	deliverMessage bool
}

func newMiniRedis(t *testing.T) *miniRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &miniRedis{ln: ln}
	go s.serve()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *miniRedis) addr() string { return s.ln.Addr().String() }

func (s *miniRedis) flush() {
	s.mu.Lock()
	s.streamExists, s.groupExists, s.deliverMessage = false, false, false
	s.mu.Unlock()
}

func (s *miniRedis) stats() (creates, reads int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.groupCreates, s.reads
}

func (s *miniRedis) setDeliver(v bool) {
	s.mu.Lock()
	s.deliverMessage = v
	s.mu.Unlock()
}

func (s *miniRedis) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.serveConn(conn)
	}
}

func (s *miniRedis) serveConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	for {
		cmd, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(cmd) == 0 {
			continue
		}
		name := strings.ToUpper(cmd[0])
		s.mu.Lock()
		var reply string
		switch name {
		case "HELLO":
			reply = "-ERR unknown command 'HELLO'\r\n"
		case "CLIENT", "AUTH", "SELECT":
			reply = "+OK\r\n"
		case "XGROUP":
			// XGROUP CREATE <key> <group> <id> MKSTREAM
			if len(cmd) >= 3 && strings.ToUpper(cmd[1]) == "CREATE" {
				s.groupCreates++
				s.streamExists, s.groupExists = true, true
				reply = "+OK\r\n"
			} else {
				reply = "+OK\r\n"
			}
		case "XAUTOCLAIM":
			if !s.streamExists || !s.groupExists {
				reply = "-NOGROUP No such key or consumer group in XAUTOCLAIM\r\n"
			} else {
				reply = "*2\r\n$3\r\n0-0\r\n*0\r\n"
			}
		case "XACK":
			if !s.streamExists || !s.groupExists {
				reply = "-NOGROUP No such key or consumer group in XACK\r\n"
			} else {
				reply = ":1\r\n"
			}
		case "XREADGROUP":
			s.reads++
			if !s.streamExists || !s.groupExists {
				reply = "-NOGROUP No such key or consumer group in XREADGROUP\r\n"
			} else if s.deliverMessage {
				s.deliverMessage = false
				key := "buf:0"
				for i := 1; i+1 < len(cmd); i++ {
					if strings.EqualFold(cmd[i], "STREAMS") {
						key = cmd[i+1]
						break
					}
				}
				reply = "*1\r\n*2\r\n" + respBulk(key) + "*1\r\n*2\r\n$3\r\n9-0\r\n" +
					"*10\r\n$1\r\nk\r\n$1\r\n1\r\n$1\r\ns\r\n$3\r\nsvc\r\n$1\r\nr\r\n$4\r\n1000\r\n$1\r\nc\r\n$1\r\n1\r\n$1\r\nd\r\n$4\r\nabc\n\r\n"
			} else {
				reply = "*0\r\n"
			}
		default:
			reply = "+OK\r\n"
		}
		s.mu.Unlock()
		if _, err := w.WriteString(reply); err != nil {
			return
		}
		if err := w.Flush(); err != nil {
			return
		}
	}
}

func respBulk(s string) string { return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n" }

// readRESPCommand reads one RESP array of bulk strings.
func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("unexpected RESP line %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	cmd := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(strings.TrimSuffix(hdr, "\n"), "\r")
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("unexpected bulk header %q", hdr)
		}
		l, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, l+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		cmd = append(cmd, string(buf[:l]))
	}
	return cmd, nil
}

func TestRedisConsumerRecoversFromNOGROUP(t *testing.T) {
	srv := newMiniRedis(t)
	c := redis.NewClient(&redis.Options{Addr: srv.addr(), Protocol: 2, MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })

	b, err := NewRedis(c, redisx.NewKeys("test:"), Config{Partitions: 1, Groups: []string{"g"}})
	require.NoError(t, err)
	rb := b.(*redisBuffer)
	ctx := context.Background()
	require.NoError(t, rb.ensure(ctx, 0))
	rb.parts[0].mu.Lock()
	ready := rb.parts[0].ready[StreamBuf]
	rb.parts[0].mu.Unlock()
	require.True(t, ready, "ensure must cache the stream as ready")

	cons, err := rb.NewConsumer("g", 0, "c1")
	require.NoError(t, err)
	c1 := cons.(*redisConsumer)

	// Simulate Redis FLUSHDB / failover: stream and group are gone while the
	// process still has ready[stream] cached.
	srv.flush()
	srv.setDeliver(true)
	createsBefore, _ := srv.stats()

	entries, err := c1.Read(ctx, 10, 0)
	require.NoError(t, err, "NOGROUP must trigger group recreation instead of an endless error")
	require.Len(t, entries, 1)
	require.Equal(t, "9-0", entries[0].ID)
	require.Equal(t, 1, entries[0].Count)
	createsAfter, reads := srv.stats()
	require.Equal(t, createsBefore+1, createsAfter, "the missing group must be recreated once")
	require.GreaterOrEqual(t, reads, 1)

	// The ready cache was rebuilt by the recovery path.
	rb.parts[0].mu.Lock()
	ready = rb.parts[0].ready[StreamBuf]
	rb.parts[0].mu.Unlock()
	require.True(t, ready)

	// A subsequent read works normally as well.
	entries, err = c1.Read(ctx, 10, 0)
	require.NoError(t, err)
	require.Empty(t, entries)

	// Ack on a vanished group clears the ready cache and recreates the group
	// immediately, so the next Read resumes without another NOGROUP round trip.
	srv.flush()
	createsBefore, _ = srv.stats()
	require.Error(t, c1.Ack(ctx, "9-0"))
	rb.parts[0].mu.Lock()
	ready = rb.parts[0].ready[StreamBuf]
	rb.parts[0].mu.Unlock()
	require.True(t, ready, "NOGROUP on ack rebuilds the cache")
	createsAfter, _ = srv.stats()
	require.Equal(t, createsBefore+1, createsAfter, "ack recovery recreates the missing group")
	_, err = c1.Read(ctx, 10, 0)
	require.NoError(t, err)
	srv.setDeliver(true)
	entries, err = c1.Read(ctx, 10, 0)
	require.NoError(t, err)
	require.Len(t, entries, 1, "reads resume after the group was rebuilt")
}
