package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/wyeye/goLogs/server/pkg/kernel"
)

func TestHourStartUSUsesBucketTimezone(t *testing.T) {
	shanghai, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	kolkata, err := time.LoadLocation("Asia/Kolkata") // UTC+05:30
	require.NoError(t, err)

	// 2025-03-01T02:30:00Z == 10:30 in Shanghai, 08:00 in Kolkata.
	utc := time.Date(2025, 3, 1, 2, 30, 0, 0, time.UTC).UnixMicro()
	require.Equal(t, time.Date(2025, 3, 1, 2, 0, 0, 0, time.UTC).UnixMicro(), HourStartUS(utc, time.UTC))
	require.Equal(t, time.Date(2025, 3, 1, 2, 0, 0, 0, time.UTC).UnixMicro(), HourStartUS(utc, shanghai))
	// Kolkata is +5:30, so 02:30Z is 08:00 local and the hour starts at 02:30Z.
	require.Equal(t, utc, HourStartUS(utc, kolkata))
	require.Equal(t, utc, HourStartUS(utc+30*60*1_000_000, kolkata))
}

func TestHourRangeExpandsToWholeHours(t *testing.T) {
	base := time.Date(2025, 3, 1, 10, 0, 0, 0, time.UTC)
	hour := base.UnixMicro()
	cases := []struct {
		name     string
		from, to int64
		wantFrom int64
		wantTo   int64
	}{
		{"exact hours", hour, hour + HourUS, hour, hour + HourUS},
		{"partial start", hour + 15*60*1_000_000, hour + HourUS, hour, hour + HourUS},
		{"partial end", hour, hour + HourUS - 1, hour, hour + HourUS},
		{"inside one hour", hour + 1, hour + 2, hour, hour + HourUS},
		{"across hours", hour + 1, hour + HourUS + 1, hour, hour + 2*HourUS},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := HourRange(kernel.MustTimeRange(c.from, c.to), time.UTC)
			require.Equal(t, c.wantFrom, got.FromUS())
			require.Equal(t, c.wantTo, got.ToUS())
		})
	}
}

func TestServiceTouchIsMonotonic(t *testing.T) {
	s := Service{}
	s.Touch(200)
	s.Touch(100) // older sighting does not move last_seen backwards
	s.Touch(300)
	require.Equal(t, int64(100), s.FirstSeenUS)
	require.Equal(t, int64(300), s.LastSeenUS)
	s.Touch(0) // ignored
	require.Equal(t, int64(300), s.LastSeenUS)
}

func TestInstanceTouchMergesAttributes(t *testing.T) {
	in := Instance{ServiceID: 1, Instance: "pod-1", Version: "1.0", Lang: "go"}
	in.Touch(500, Attributes{Version: "1.1", Env: "", Host: "h1", Lang: "", SDK: "sdk"})
	require.Equal(t, int64(500), in.FirstSeenUS)
	require.Equal(t, int64(500), in.LastSeenUS)
	require.Equal(t, "1.1", in.Version)
	require.Equal(t, "go", in.Lang, "empty new value keeps the known one")
	require.Equal(t, "h1", in.Host)
	require.Equal(t, "sdk", in.SDK)
	in.Touch(400, Attributes{Version: "0.9"})
	require.Equal(t, int64(400), in.FirstSeenUS)
	require.Equal(t, int64(500), in.LastSeenUS)
	require.Equal(t, "0.9", in.Version)
	in.Touch(900, Attributes{})
	require.Equal(t, int64(900), in.LastSeenUS)
	require.Equal(t, "0.9", in.Version)
}

func TestNormalizeAndValidate(t *testing.T) {
	require.Equal(t, "order-svc", NormalizeName("  order-svc  ", MaxServiceNameLen))
	long := make([]byte, MaxServiceNameLen+10)
	for i := range long {
		long[i] = 'a'
	}
	require.Len(t, NormalizeName(string(long), MaxServiceNameLen), MaxServiceNameLen)

	require.NoError(t, ValidateServiceName("order-svc"))
	require.ErrorIs(t, ValidateServiceName(""), ErrInvalidService)
	require.ErrorIs(t, ValidateServiceName(string(long)), ErrInvalidService)
	require.ErrorIs(t, ValidateServiceName("a\x00b"), ErrInvalidService)

	require.NoError(t, ValidateInstanceName(""))
	require.NoError(t, ValidateInstanceName("pod-1"))
	require.ErrorIs(t, ValidateInstanceName("a\x01b"), ErrInvalidService)
}

func TestSortedLangs(t *testing.T) {
	insts := []Instance{{Lang: "java"}, {Lang: "go"}, {Lang: ""}, {Lang: "java"}, {Lang: "go"}}
	require.Equal(t, []string{"go", "java"}, SortedLangs(insts))
	require.Empty(t, SortedLangs(nil))
}

func TestUsageTotalsAdd(t *testing.T) {
	var t0 UsageTotals
	t0.Add(UsageTotals{Records: 1, Bytes: 2, DroppedRecords: 3, DroppedBytes: 4, WarnCount: 5, ErrorCount: 6})
	t0.Add(UsageTotals{Records: 10, ErrorCount: 1})
	require.Equal(t, UsageTotals{Records: 11, Bytes: 2, DroppedRecords: 3, DroppedBytes: 4, WarnCount: 5, ErrorCount: 7}, t0)
}
