package glseg

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"sort"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	tracingdomain "github.com/wyeye/goLogs/server/internal/tracing/domain"
	"github.com/wyeye/goLogs/server/pkg/kernel"
	"github.com/wyeye/goLogs/server/pkg/textindex"
)

const (
	// maxBlockInstances caps the per-block unique instance list stored in
	// BlockMeta. Beyond this count Instances is omitted (conservative: no
	// instance pruning for that block).
	maxBlockInstances = 32

	// logBlockFrameHeaderSize is the 3x uint32 frame length prefix inside a
	// v2 log block payload (hot, text, cold compressed zstd frame lengths).
	logBlockFrameHeaderSize = 12

	// spanBlockFrameHeaderSize is the 2x uint32 frame length prefix inside a
	// v2 span block payload (hot, cold compressed zstd frame lengths).
	spanBlockFrameHeaderSize = 8
)

// levelBit maps a kernel.Level to a single bit in BlockMeta.LevelMask.
func levelBit(l kernel.Level) uint8 {
	switch l {
	case kernel.LevelDebug:
		return 1 << 0
	case kernel.LevelInfo:
		return 1 << 1
	case kernel.LevelWarn:
		return 1 << 2
	case kernel.LevelError:
		return 1 << 3
	case kernel.LevelFatal:
		return 1 << 4
	default:
		return 1 << 5
	}
}

// levelMinMask returns the bitmask of all levels >= min (plus the unknown bit
// so unknown levels are never erroneously pruned).
func levelMinMask(min kernel.Level) uint8 {
	if min == 0 {
		return 0xFF
	}
	var m uint8 = 1 << 5
	for _, l := range [...]kernel.Level{
		kernel.LevelDebug, kernel.LevelInfo, kernel.LevelWarn, kernel.LevelError, kernel.LevelFatal,
	} {
		if l >= min {
			m |= levelBit(l)
		}
	}
	return m
}

// RawLogRow is the columnar intermediate representation of one LogRecord. Its
// optional Fields map is stored as raw JSON bytes so builders and Compactor
// streaming merges never marshal or unmarshal Fields JSON on every row.
type RawLogRow struct {
	ID         kernel.RecordID
	TsUS       int64
	RecvUS     int64
	Level      kernel.Level
	Service    string
	Instance   string
	TraceID    kernel.TraceID
	SpanID     kernel.SpanID
	Logger     string
	Thread     string
	Caller     string
	Msg        string
	HasError   bool
	ErrType    string
	ErrMessage string
	ErrStack   string
	FieldsJSON []byte
	Flags      kernel.Flags
}

// rawLogRowFromRecord converts a domain LogRecord into a RawLogRow.
func rawLogRowFromRecord(rec *logdomain.LogRecord) (RawLogRow, error) {
	r := RawLogRow{
		ID:       rec.ID,
		TsUS:     rec.TsUS,
		RecvUS:   rec.RecvUS,
		Level:    rec.Level,
		Service:  rec.Service,
		Instance: rec.Instance,
		TraceID:  rec.TraceID,
		SpanID:   rec.SpanID,
		Logger:   rec.Logger,
		Thread:   rec.Thread,
		Caller:   rec.Caller,
		Msg:      rec.Msg,
		Flags:    rec.Flags,
	}
	if rec.Error != nil {
		r.HasError = true
		r.ErrType = rec.Error.Type
		r.ErrMessage = rec.Error.Message
		r.ErrStack = rec.Error.Stack
	}
	if len(rec.Fields) > 0 {
		fb, err := marshalFlatMap(rec.Fields)
		if err != nil {
			return RawLogRow{}, fmt.Errorf("glseg: encode log fields %s: %w", rec.ID, err)
		}
		r.FieldsJSON = fb
	}
	return r, nil
}

// estimateLogRowRawBytes returns a deterministic uncompressed byte estimate of
// r used for block cutting and RawBytes accounting across Builder and
// StreamEncoder.
func estimateLogRowRawBytes(r *RawLogRow) int {
	n := 48 +
		len(r.Service) + len(r.Instance) +
		len(r.TraceID) + len(r.SpanID) +
		len(r.Logger) + len(r.Thread) + len(r.Caller) +
		len(r.Msg) + len(r.FieldsJSON)
	if r.HasError {
		n += 16 + len(r.ErrType) + len(r.ErrMessage) + len(r.ErrStack)
	}
	return n
}

// RawSpanRow is the columnar intermediate representation of one Span.
type RawSpanRow struct {
	TraceID       kernel.TraceID
	SpanID        kernel.SpanID
	ParentSpanID  kernel.SpanID
	Service       string
	Instance      string
	Name          string
	Kind          tracingdomain.SpanKind
	StartUS       int64
	DurationUS    int64
	Status        tracingdomain.SpanStatus
	StatusMessage string
	AttrsJSON     []byte
	RecvUS        int64
	Flags         kernel.Flags
}

func rawSpanRowFromSpan(sp *tracingdomain.Span) (RawSpanRow, error) {
	r := RawSpanRow{
		TraceID:       sp.TraceID,
		SpanID:        sp.SpanID,
		ParentSpanID:  sp.ParentSpanID,
		Service:       sp.Service,
		Instance:      sp.Instance,
		Name:          sp.Name,
		Kind:          sp.Kind,
		StartUS:       sp.StartUS,
		DurationUS:    sp.DurationUS,
		Status:        sp.Status,
		StatusMessage: sp.StatusMessage,
		RecvUS:        sp.RecvUS,
		Flags:         sp.Flags,
	}
	if len(sp.Attrs) > 0 {
		ab, err := marshalFlatMap(sp.Attrs)
		if err != nil {
			return RawSpanRow{}, fmt.Errorf("glseg: encode span attrs %s/%s: %w", sp.TraceID, sp.SpanID, err)
		}
		r.AttrsJSON = ab
	}
	return r, nil
}

func estimateSpanRowRawBytes(r *RawSpanRow) int {
	return 48 +
		len(r.TraceID) + len(r.SpanID) + len(r.ParentSpanID) +
		len(r.Service) + len(r.Instance) + len(r.Name) +
		len(r.StatusMessage) + len(r.AttrsJSON)
}

// ---------------------------------------------------------------------------
// Columnar primitive encoders/decoders
// ---------------------------------------------------------------------------

// dictEncoder builds a deterministic block-local string dictionary (ordered by
// first occurrence) and row indices.
type dictEncoder struct {
	vals []string
	idx  map[string]uint32
	rows []uint32
}

func (d *dictEncoder) reset(n int) {
	d.vals = d.vals[:0]
	if d.idx == nil {
		d.idx = make(map[string]uint32, 16)
	} else {
		clear(d.idx)
	}
	if cap(d.rows) < n {
		d.rows = make([]uint32, 0, n)
	} else {
		d.rows = d.rows[:0]
	}
}

func (d *dictEncoder) add(s string) {
	id, ok := d.idx[s]
	if !ok {
		id = uint32(len(d.vals))
		d.idx[s] = id
		d.vals = append(d.vals, s)
	}
	d.rows = append(d.rows, id)
}

func (d *dictEncoder) appendEncoded(dst []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(d.vals)))
	for _, v := range d.vals {
		dst = binary.AppendUvarint(dst, uint64(len(v)))
		dst = append(dst, v...)
	}
	if len(d.vals) <= 1 {
		// All rows share dict[0] (or 0 rows): omit indices completely.
		return dst
	}
	if len(d.vals) <= 256 {
		for _, id := range d.rows {
			dst = append(dst, byte(id))
		}
		return dst
	}
	for _, id := range d.rows {
		dst = binary.AppendUvarint(dst, uint64(id))
	}
	return dst
}

type decodedDict struct {
	vals []string
	// When len(vals) == 1, small and large are nil and every row has index 0.
	// When 2 <= len(vals) <= 256, small aliases the decompressed byte buffer (0 allocs).
	// When len(vals) > 256, large holds uint32 indices.
	small []byte
	large []uint32
}

func (d *decodedDict) at(i int) string {
	if len(d.vals) == 0 {
		return ""
	}
	if len(d.vals) == 1 {
		return d.vals[0]
	}
	if d.small != nil {
		return d.vals[d.small[i]]
	}
	return d.vals[d.large[i]]
}

func (d *decodedDict) indexOf(s string) int {
	for i, v := range d.vals {
		if v == s {
			return i
		}
	}
	return -1
}

func (d *decodedDict) rowIdx(i int) int {
	if len(d.vals) <= 1 {
		return 0
	}
	if d.small != nil {
		return int(d.small[i])
	}
	return int(d.large[i])
}

func readDictCol(src []byte, pos, nRows int) (decodedDict, int, error) {
	nVals, m := binary.Uvarint(src[pos:])
	if m <= 0 || nVals > uint64(nRows+1) || nVals > uint64(len(src)-pos-m) {
		return decodedDict{}, 0, fmt.Errorf("%w: dict length", ErrCorrupt)
	}
	pos += m
	if nRows > 0 && nVals == 0 {
		return decodedDict{}, 0, fmt.Errorf("%w: empty dict for non-empty block", ErrCorrupt)
	}
	vals := make([]string, nVals)
	for i := uint64(0); i < nVals; i++ {
		l, k := binary.Uvarint(src[pos:])
		if k <= 0 || l > uint64(len(src)-pos-k) {
			return decodedDict{}, 0, fmt.Errorf("%w: dict string length", ErrCorrupt)
		}
		pos += k
		vals[i] = string(src[pos : pos+int(l)])
		pos += int(l)
	}
	if nVals <= 1 {
		return decodedDict{vals: vals}, pos, nil
	}
	if nVals <= 256 {
		if nRows > len(src)-pos {
			return decodedDict{}, 0, fmt.Errorf("%w: truncated dict byte indices", ErrCorrupt)
		}
		small := src[pos : pos+nRows]
		for _, idx := range small {
			if uint64(idx) >= nVals {
				return decodedDict{}, 0, fmt.Errorf("%w: dict index out of range", ErrCorrupt)
			}
		}
		return decodedDict{vals: vals, small: small}, pos + nRows, nil
	}
	large := make([]uint32, nRows)
	for i := 0; i < nRows; i++ {
		id, k := binary.Uvarint(src[pos:])
		if k <= 0 || id >= nVals {
			return decodedDict{}, 0, fmt.Errorf("%w: dict uvarint index", ErrCorrupt)
		}
		pos += k
		large[i] = uint32(id)
	}
	return decodedDict{vals: vals, large: large}, pos, nil
}

func appendDeltaVarints(dst []byte, vals []int64) []byte {
	var prev int64
	for i, v := range vals {
		if i == 0 {
			dst = binary.AppendVarint(dst, v)
		} else {
			dst = binary.AppendVarint(dst, v-prev)
		}
		prev = v
	}
	return dst
}

func readDeltaVarints(src []byte, pos, nRows int) ([]int64, int, error) {
	out := make([]int64, nRows)
	var prev int64
	for i := 0; i < nRows; i++ {
		d, m := binary.Varint(src[pos:])
		if m <= 0 {
			return nil, 0, fmt.Errorf("%w: truncated delta varint", ErrCorrupt)
		}
		pos += m
		if i == 0 {
			prev = d
		} else {
			prev += d
		}
		out[i] = prev
	}
	return out, pos, nil
}

// hexID encodings:
//
//	tag 0: empty string ""
//	tag 1: fixed rawLen raw bytes (lower-case hex of length 2*rawLen)
//	tag 2: uvarint(len) + verbatim bytes (preserves non-hex / uppercase losslessly)
func isLowerHexLen(s string, n int) bool {
	if len(s) != n {
		return false
	}
	for i := 0; i < n; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func appendHexIDCol(dst []byte, nRows int, rawLen int, at func(i int) string) []byte {
	allEmpty := true
	for i := 0; i < nRows; i++ {
		if at(i) != "" {
			allEmpty = false
			break
		}
	}
	if allEmpty {
		return append(dst, 0) // mode 0: all empty
	}
	dst = append(dst, 1) // mode 1: per-row tagged
	hexLen := rawLen * 2
	var rawBuf [16]byte
	for i := 0; i < nRows; i++ {
		s := at(i)
		if s == "" {
			dst = append(dst, 0)
			continue
		}
		if isLowerHexLen(s, hexLen) {
			if _, err := hex.Decode(rawBuf[:rawLen], []byte(s)); err == nil {
				dst = append(dst, 1)
				dst = append(dst, rawBuf[:rawLen]...)
				continue
			}
		}
		dst = append(dst, 2)
		dst = binary.AppendUvarint(dst, uint64(len(s)))
		dst = append(dst, s...)
	}
	return dst
}

// decodedHexIDCol holds raw references into the decompressed hot buffer so
// filtering compares bytes without allocating strings!
type decodedHexIDCol struct {
	allEmpty bool
	rawLen   int
	tags     []byte   // per-row tag (0, 1, 2)
	offs     []uint32 // offset in data for tag 1 or 2
	lens     []uint32 // length in data for tag 2
	data     []byte   // backing decompressed buffer
}

func readHexIDCol(src []byte, pos, nRows, rawLen int) (decodedHexIDCol, int, error) {
	if pos >= len(src) {
		return decodedHexIDCol{}, 0, fmt.Errorf("%w: truncated hex id mode", ErrCorrupt)
	}
	mode := src[pos]
	pos++
	if mode == 0 {
		return decodedHexIDCol{allEmpty: true, rawLen: rawLen}, pos, nil
	}
	if mode != 1 {
		return decodedHexIDCol{}, 0, fmt.Errorf("%w: invalid hex id mode %d", ErrCorrupt, mode)
	}
	tags := make([]byte, nRows)
	offs := make([]uint32, nRows)
	lens := make([]uint32, nRows)
	for i := 0; i < nRows; i++ {
		if pos >= len(src) {
			return decodedHexIDCol{}, 0, fmt.Errorf("%w: truncated hex id tag", ErrCorrupt)
		}
		t := src[pos]
		pos++
		tags[i] = t
		switch t {
		case 0:
		case 1:
			if rawLen > len(src)-pos {
				return decodedHexIDCol{}, 0, fmt.Errorf("%w: truncated hex id bytes", ErrCorrupt)
			}
			offs[i] = uint32(pos)
			pos += rawLen
		case 2:
			l, m := binary.Uvarint(src[pos:])
			if m <= 0 || l > uint64(len(src)-pos-m) {
				return decodedHexIDCol{}, 0, fmt.Errorf("%w: truncated verbatim id", ErrCorrupt)
			}
			pos += m
			offs[i] = uint32(pos)
			lens[i] = uint32(l)
			pos += int(l)
		default:
			return decodedHexIDCol{}, 0, fmt.Errorf("%w: invalid hex id tag %d", ErrCorrupt, t)
		}
	}
	return decodedHexIDCol{
		rawLen: rawLen,
		tags:   tags,
		offs:   offs,
		lens:   lens,
		data:   src,
	}, pos, nil
}

// equals compares row i against want without allocating a hex string.
// wantRaw must be the decoded rawLen bytes of want when wantIsRaw is true.
func (c *decodedHexIDCol) equals(i int, want string, wantRaw []byte, wantIsRaw bool) bool {
	if c.allEmpty {
		return want == ""
	}
	switch c.tags[i] {
	case 0:
		return want == ""
	case 1:
		off := int(c.offs[i])
		raw := c.data[off : off+c.rawLen]
		if wantIsRaw {
			return bytes.Equal(raw, wantRaw)
		}
		var hexBuf [32]byte
		hex.Encode(hexBuf[:c.rawLen*2], raw)
		return string(hexBuf[:c.rawLen*2]) == want
	case 2:
		off := int(c.offs[i])
		l := int(c.lens[i])
		return string(c.data[off:off+l]) == want
	}
	return false
}

// stringAt materializes the string form of row i (only called for output rows).
func (c *decodedHexIDCol) stringAt(i int) string {
	if c.allEmpty {
		return ""
	}
	switch c.tags[i] {
	case 0:
		return ""
	case 1:
		off := int(c.offs[i])
		return hex.EncodeToString(c.data[off : off+c.rawLen])
	case 2:
		off := int(c.offs[i])
		l := int(c.lens[i])
		return string(c.data[off : off+l])
	}
	return ""
}

// Sparse bytes column: [uvarint count] + count * [delta-uvarint rowIdx][uvarint len][bytes]
func appendSparseBytesCol(dst []byte, nRows int, at func(i int) []byte) []byte {
	count := 0
	for i := 0; i < nRows; i++ {
		if len(at(i)) > 0 {
			count++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(count))
	if count == 0 {
		return dst
	}
	prevIdx := -1
	for i := 0; i < nRows; i++ {
		b := at(i)
		if len(b) == 0 {
			continue
		}
		if prevIdx < 0 {
			dst = binary.AppendUvarint(dst, uint64(i))
		} else {
			dst = binary.AppendUvarint(dst, uint64(i-prevIdx))
		}
		prevIdx = i
		dst = binary.AppendUvarint(dst, uint64(len(b)))
		dst = append(dst, b...)
	}
	return dst
}

type decodedSparseCol struct {
	// Parallel sorted arrays of row indices and byte slices aliasing the buffer.
	rows []uint32
	vals [][]byte
}

func (c *decodedSparseCol) at(row int) []byte {
	if len(c.rows) == 0 {
		return nil
	}
	target := uint32(row)
	lo, hi := 0, len(c.rows)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if c.rows[mid] < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo < len(c.rows) && c.rows[lo] == target {
		return c.vals[lo]
	}
	return nil
}

func readSparseBytesCol(src []byte, pos, nRows int) (decodedSparseCol, int, error) {
	cnt, m := binary.Uvarint(src[pos:])
	if m <= 0 || cnt > uint64(nRows) || cnt > uint64(len(src)-pos-m)/2 {
		return decodedSparseCol{}, 0, fmt.Errorf("%w: sparse count", ErrCorrupt)
	}
	pos += m
	if cnt == 0 {
		return decodedSparseCol{}, pos, nil
	}
	rows := make([]uint32, cnt)
	vals := make([][]byte, cnt)
	var prev uint64
	for i := uint64(0); i < cnt; i++ {
		d, k := binary.Uvarint(src[pos:])
		if k <= 0 {
			return decodedSparseCol{}, 0, fmt.Errorf("%w: sparse index", ErrCorrupt)
		}
		pos += k
		if i == 0 {
			prev = d
		} else {
			if d == 0 {
				return decodedSparseCol{}, 0, fmt.Errorf("%w: sparse non-increasing index", ErrCorrupt)
			}
			prev += d
		}
		if prev >= uint64(nRows) {
			return decodedSparseCol{}, 0, fmt.Errorf("%w: sparse index out of bounds", ErrCorrupt)
		}
		l, k := binary.Uvarint(src[pos:])
		if k <= 0 || l > uint64(len(src)-pos-k) {
			return decodedSparseCol{}, 0, fmt.Errorf("%w: sparse length", ErrCorrupt)
		}
		pos += k
		rows[i] = uint32(prev)
		vals[i] = src[pos : pos+int(l)]
		pos += int(l)
	}
	return decodedSparseCol{rows: rows, vals: vals}, pos, nil
}

// ---------------------------------------------------------------------------
// Log block encoding & decoding
// ---------------------------------------------------------------------------

// logBlockScratch reuses scratch buffers across blocks inside one encoder.
type logBlockScratch struct {
	hotBuf  []byte
	textBuf []byte
	coldBuf []byte
	compHot []byte
	compTxt []byte
	compCld []byte
	ts      []int64
	ids     []int64
	recvs   []int64
	svcDict dictEncoder
	insDict dictEncoder
	logDict dictEncoder
	thrDict dictEncoder
	calDict dictEncoder
}

// encodeLogBlock encodes rows into a v2 columnar log block payload and also
// returns the block's LevelMask and sorted unique Instances (nil if >32).
func encodeLogBlock(rows []RawLogRow, zstdLevel int, sc *logBlockScratch) (payload []byte, levelMask uint8, instances []string, err error) {
	n := len(rows)
	if n == 0 {
		return nil, 0, nil, fmt.Errorf("%w: empty block", ErrCorrupt)
	}
	if sc == nil {
		sc = &logBlockScratch{}
	}

	// ---- 1. Hot column group ----
	if cap(sc.ts) < n {
		sc.ts = make([]int64, n)
		sc.ids = make([]int64, n)
		sc.recvs = make([]int64, n)
	} else {
		sc.ts = sc.ts[:n]
		sc.ids = sc.ids[:n]
		sc.recvs = sc.recvs[:n]
	}
	sc.svcDict.reset(n)
	sc.insDict.reset(n)
	for i := range rows {
		r := &rows[i]
		sc.ts[i] = r.TsUS
		sc.ids[i] = int64(r.ID)
		sc.recvs[i] = r.RecvUS
		levelMask |= levelBit(r.Level)
		sc.svcDict.add(r.Service)
		sc.insDict.add(r.Instance)
	}
	// Derive sorted non-empty unique instances from the already-built dictionary!
	nonEmptyIns := 0
	for _, v := range sc.insDict.vals {
		if v != "" {
			nonEmptyIns++
		}
	}
	if nonEmptyIns > 0 && nonEmptyIns <= maxBlockInstances {
		instances = make([]string, 0, nonEmptyIns)
		for _, v := range sc.insDict.vals {
			if v != "" {
				instances = append(instances, v)
			}
		}
		sort.Strings(instances)
	}

	hot := sc.hotBuf[:0]
	hot = appendDeltaVarints(hot, sc.ts)
	hot = appendDeltaVarints(hot, sc.ids)
	hot = appendDeltaVarints(hot, sc.recvs)
	for i := range rows {
		hot = append(hot, byte(rows[i].Level))
	}
	for i := range rows {
		hot = binary.AppendUvarint(hot, uint64(rows[i].Flags))
	}
	hot = sc.svcDict.appendEncoded(hot)
	hot = sc.insDict.appendEncoded(hot)
	hot = appendHexIDCol(hot, n, 16, func(i int) string { return string(rows[i].TraceID) })
	hot = appendHexIDCol(hot, n, 8, func(i int) string { return string(rows[i].SpanID) })
	sc.hotBuf = hot

	// ---- 2. Text column group ----
	txt := sc.textBuf[:0]
	errCount := 0
	for i := range rows {
		msg := rows[i].Msg
		txt = binary.AppendUvarint(txt, uint64(len(msg)))
		txt = append(txt, msg...)
		if rows[i].HasError {
			errCount++
		}
	}
	txt = binary.AppendUvarint(txt, uint64(errCount))
	if errCount > 0 {
		for i := range rows {
			if rows[i].HasError {
				txt = append(txt, 1)
			} else {
				txt = append(txt, 0)
			}
		}
		for i := range rows {
			if !rows[i].HasError {
				continue
			}
			t := rows[i].ErrType
			m := rows[i].ErrMessage
			txt = binary.AppendUvarint(txt, uint64(len(t)))
			txt = append(txt, t...)
			txt = binary.AppendUvarint(txt, uint64(len(m)))
			txt = append(txt, m...)
		}
	}
	sc.textBuf = txt

	// ---- 3. Cold payload column group ----
	sc.logDict.reset(n)
	sc.thrDict.reset(n)
	sc.calDict.reset(n)
	for i := range rows {
		sc.logDict.add(rows[i].Logger)
		sc.thrDict.add(rows[i].Thread)
		sc.calDict.add(rows[i].Caller)
	}
	cld := sc.coldBuf[:0]
	cld = sc.logDict.appendEncoded(cld)
	cld = sc.thrDict.appendEncoded(cld)
	cld = sc.calDict.appendEncoded(cld)
	cld = appendSparseBytesCol(cld, n, func(i int) []byte {
		if !rows[i].HasError || rows[i].ErrStack == "" {
			return nil
		}
		return []byte(rows[i].ErrStack)
	})
	cld = appendSparseBytesCol(cld, n, func(i int) []byte { return rows[i].FieldsJSON })
	sc.coldBuf = cld

	// Compress each column group independently with pooled zstd encoder.
	enc, err := getZstdEncoder(zstdLevel)
	if err != nil {
		return nil, 0, nil, err
	}
	defer putZstdEncoder(zstdLevel, enc)

	sc.compHot = enc.EncodeAll(hot, sc.compHot[:0])
	sc.compTxt = enc.EncodeAll(txt, sc.compTxt[:0])
	sc.compCld = enc.EncodeAll(cld, sc.compCld[:0])

	totalLen := logBlockFrameHeaderSize + len(sc.compHot) + len(sc.compTxt) + len(sc.compCld)
	if int64(totalLen) > MaxBlockCompBytes {
		return nil, 0, nil, fmt.Errorf("%w: compressed block larger than %d bytes", ErrCorrupt, MaxBlockCompBytes)
	}
	payload = make([]byte, totalLen)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(len(sc.compHot)))
	binary.LittleEndian.PutUint32(payload[4:8], uint32(len(sc.compTxt)))
	binary.LittleEndian.PutUint32(payload[8:12], uint32(len(sc.compCld)))
	off := logBlockFrameHeaderSize
	off += copy(payload[off:], sc.compHot)
	off += copy(payload[off:], sc.compTxt)
	copy(payload[off:], sc.compCld)
	return payload, levelMask, instances, nil
}

// EncodeLogBlockPayload encodes recs in their given order into a single v2
// columnar log block payload and returns the payload plus estimated raw bytes.
func EncodeLogBlockPayload(recs []logdomain.LogRecord, zstdLevel int) ([]byte, int64, error) {
	if zstdLevel == 0 {
		zstdLevel = DefaultZstdLevel
	}
	raws := make([]RawLogRow, len(recs))
	var rawTotal int64
	for i := range recs {
		r, err := rawLogRowFromRecord(&recs[i])
		if err != nil {
			return nil, 0, err
		}
		raws[i] = r
		rawTotal += int64(estimateLogRowRawBytes(&r))
	}
	payload, _, _, err := encodeLogBlock(raws, zstdLevel, nil)
	if err != nil {
		return nil, 0, err
	}
	return payload, rawTotal, nil
}

// LogRowFilter pushes query predicates directly into columnar block decoding.
// The zero value matches every row (full decode).
type LogRowFilter struct {
	HasRange  bool
	Range     kernel.TimeRange
	RecordID  kernel.RecordID
	Services  []string
	Instance  string
	LevelMin  kernel.Level
	TraceID   kernel.TraceID
	SpanID    kernel.SpanID
	HasAfter  bool
	AfterTsUS int64
	AfterID   kernel.RecordID
	Desc      bool
	Keywords  *textindex.KeywordQuery
	// MaxRows, when > 0, stops materializing once MaxRows matching distinct-id
	// rows have been collected in query order (newest-first when Desc is true,
	// oldest-first otherwise).
	MaxRows int
}

type logHotCols struct {
	ts       []int64
	ids      []int64
	recvs    []int64
	levels   []byte
	flags    []uint16
	services decodedDict
	insts    decodedDict
	traces   decodedHexIDCol
	spans    decodedHexIDCol
}

func decodeLogHot(raw []byte, nRows int) (logHotCols, error) {
	pos := 0
	ts, pos, err := readDeltaVarints(raw, pos, nRows)
	if err != nil {
		return logHotCols{}, err
	}
	ids, pos, err := readDeltaVarints(raw, pos, nRows)
	if err != nil {
		return logHotCols{}, err
	}
	recvs, pos, err := readDeltaVarints(raw, pos, nRows)
	if err != nil {
		return logHotCols{}, err
	}
	if nRows > len(raw)-pos {
		return logHotCols{}, fmt.Errorf("%w: truncated levels", ErrCorrupt)
	}
	levels := raw[pos : pos+nRows]
	pos += nRows

	flags := make([]uint16, nRows)
	for i := 0; i < nRows; i++ {
		v, m := binary.Uvarint(raw[pos:])
		if m <= 0 || v > 0xFFFF {
			return logHotCols{}, fmt.Errorf("%w: invalid flags", ErrCorrupt)
		}
		pos += m
		flags[i] = uint16(v)
	}
	services, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return logHotCols{}, err
	}
	insts, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return logHotCols{}, err
	}
	traces, pos, err := readHexIDCol(raw, pos, nRows, 16)
	if err != nil {
		return logHotCols{}, err
	}
	spans, pos, err := readHexIDCol(raw, pos, nRows, 8)
	if err != nil {
		return logHotCols{}, err
	}
	if pos != len(raw) {
		return logHotCols{}, fmt.Errorf("%w: trailing hot bytes (%d)", ErrCorrupt, len(raw)-pos)
	}
	return logHotCols{
		ts: ts, ids: ids, recvs: recvs, levels: levels, flags: flags,
		services: services, insts: insts, traces: traces, spans: spans,
	}, nil
}

type logTextCols struct {
	msgOff   []uint32
	msgLen   []uint32
	hasErr   []byte // nil when errCount == 0
	errIdx   []int32
	errTypeO []uint32
	errTypeL []uint32
	errMsgO  []uint32
	errMsgL  []uint32
	buf      []byte
}

func decodeLogText(raw []byte, nRows int) (logTextCols, error) {
	pos := 0
	msgOff := make([]uint32, nRows)
	msgLen := make([]uint32, nRows)
	for i := 0; i < nRows; i++ {
		l, m := binary.Uvarint(raw[pos:])
		if m <= 0 || l > uint64(len(raw)-pos-m) {
			return logTextCols{}, fmt.Errorf("%w: truncated msg", ErrCorrupt)
		}
		pos += m
		msgOff[i] = uint32(pos)
		msgLen[i] = uint32(l)
		pos += int(l)
	}
	errCnt, m := binary.Uvarint(raw[pos:])
	if m <= 0 || errCnt > uint64(nRows) || (errCnt > 0 && errCnt > uint64(len(raw)-pos-m)/2) {
		return logTextCols{}, fmt.Errorf("%w: bad error count", ErrCorrupt)
	}
	pos += m
	out := logTextCols{msgOff: msgOff, msgLen: msgLen, buf: raw}
	if errCnt > 0 {
		if nRows > len(raw)-pos {
			return logTextCols{}, fmt.Errorf("%w: truncated has_error", ErrCorrupt)
		}
		hasErr := raw[pos : pos+nRows]
		pos += nRows
		errIdx := make([]int32, nRows)
		errTypeO := make([]uint32, errCnt)
		errTypeL := make([]uint32, errCnt)
		errMsgO := make([]uint32, errCnt)
		errMsgL := make([]uint32, errCnt)
		seen := uint64(0)
		for i := 0; i < nRows; i++ {
			if hasErr[i] == 0 {
				errIdx[i] = -1
				continue
			}
			if hasErr[i] != 1 || seen >= errCnt {
				return logTextCols{}, fmt.Errorf("%w: bad has_error flag", ErrCorrupt)
			}
			errIdx[i] = int32(seen)
			tl, k := binary.Uvarint(raw[pos:])
			if k <= 0 || tl > uint64(len(raw)-pos-k) {
				return logTextCols{}, fmt.Errorf("%w: truncated err_type", ErrCorrupt)
			}
			pos += k
			errTypeO[seen] = uint32(pos)
			errTypeL[seen] = uint32(tl)
			pos += int(tl)

			ml, k := binary.Uvarint(raw[pos:])
			if k <= 0 || ml > uint64(len(raw)-pos-k) {
				return logTextCols{}, fmt.Errorf("%w: truncated err_msg", ErrCorrupt)
			}
			pos += k
			errMsgO[seen] = uint32(pos)
			errMsgL[seen] = uint32(ml)
			pos += int(ml)
			seen++
		}
		if seen != errCnt {
			return logTextCols{}, fmt.Errorf("%w: error count mismatch", ErrCorrupt)
		}
		out.hasErr = hasErr
		out.errIdx = errIdx
		out.errTypeO = errTypeO
		out.errTypeL = errTypeL
		out.errMsgO = errMsgO
		out.errMsgL = errMsgL
	}
	if pos != len(raw) {
		return logTextCols{}, fmt.Errorf("%w: trailing text bytes (%d)", ErrCorrupt, len(raw)-pos)
	}
	return out, nil
}

func (t *logTextCols) msgBytes(i int) []byte {
	o, l := t.msgOff[i], t.msgLen[i]
	return t.buf[o : o+l]
}

func (t *logTextCols) errTypeBytes(i int) []byte {
	if t.hasErr == nil || t.errIdx[i] < 0 {
		return nil
	}
	ei := t.errIdx[i]
	o, l := t.errTypeO[ei], t.errTypeL[ei]
	return t.buf[o : o+l]
}

func (t *logTextCols) errMsgBytes(i int) []byte {
	if t.hasErr == nil || t.errIdx[i] < 0 {
		return nil
	}
	ei := t.errIdx[i]
	o, l := t.errMsgO[ei], t.errMsgL[ei]
	return t.buf[o : o+l]
}

type logColdCols struct {
	loggers decodedDict
	threads decodedDict
	callers decodedDict
	stacks  decodedSparseCol
	fields  decodedSparseCol
}

func decodeLogCold(raw []byte, nRows int) (logColdCols, error) {
	pos := 0
	loggers, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return logColdCols{}, err
	}
	threads, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return logColdCols{}, err
	}
	callers, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return logColdCols{}, err
	}
	stacks, pos, err := readSparseBytesCol(raw, pos, nRows)
	if err != nil {
		return logColdCols{}, err
	}
	fields, pos, err := readSparseBytesCol(raw, pos, nRows)
	if err != nil {
		return logColdCols{}, err
	}
	if pos != len(raw) {
		return logColdCols{}, fmt.Errorf("%w: trailing cold bytes (%d)", ErrCorrupt, len(raw)-pos)
	}
	return logColdCols{
		loggers: loggers, threads: threads, callers: callers, stacks: stacks, fields: fields,
	}, nil
}

func splitLogFrames(payload []byte) (hotF, txtF, cldF []byte, err error) {
	if len(payload) < logBlockFrameHeaderSize {
		return nil, nil, nil, fmt.Errorf("%w: truncated log block frame header", ErrCorrupt)
	}
	hotLen := int(binary.LittleEndian.Uint32(payload[0:4]))
	txtLen := int(binary.LittleEndian.Uint32(payload[4:8]))
	cldLen := int(binary.LittleEndian.Uint32(payload[8:12]))
	if int64(logBlockFrameHeaderSize)+int64(hotLen)+int64(txtLen)+int64(cldLen) != int64(len(payload)) {
		return nil, nil, nil, fmt.Errorf("%w: log block frame lengths mismatch", ErrCorrupt)
	}
	off := logBlockFrameHeaderSize
	hotF = payload[off : off+hotLen]
	off += hotLen
	txtF = payload[off : off+txtLen]
	off += txtLen
	cldF = payload[off : off+cldLen]
	return hotF, txtF, cldF, nil
}

// decodeLogBlockFiltered decodes one verified v2 log block payload with
// predicate pushdown and late materialization.
func decodeLogBlockFiltered(payload []byte, nRows int, flt LogRowFilter) ([]logdomain.LogRecord, error) {
	if nRows == 0 {
		return nil, nil
	}
	hotF, txtF, cldF, err := splitLogFrames(payload)
	if err != nil {
		return nil, err
	}

	// Step 1: Decompress & decode ONLY the tiny hot column group.
	hotRaw, err := zstdDecodeAll(hotF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	hot, err := decodeLogHot(hotRaw, nRows)
	if err != nil {
		return nil, err
	}

	// Precompute dictionary/hex match helpers for hot filtering (O(1) per row).
	var svcAllowed []bool
	if len(flt.Services) > 0 {
		svcAllowed = make([]bool, len(hot.services.vals))
		anySvc := false
		for idx, sv := range hot.services.vals {
			for _, want := range flt.Services {
				if sv == want {
					svcAllowed[idx] = true
					anySvc = true
					break
				}
			}
		}
		if !anySvc {
			return nil, nil // entire block excluded without touching text/cold!
		}
	}
	wantInstIdx := -1
	if flt.Instance != "" {
		wantInstIdx = hot.insts.indexOf(flt.Instance)
		if wantInstIdx < 0 {
			return nil, nil // entire block excluded!
		}
	}
	var wantTraceRaw [16]byte
	wantTraceIsRaw := false
	if flt.TraceID != "" {
		if hot.traces.allEmpty {
			return nil, nil
		}
		if isLowerHexLen(string(flt.TraceID), 32) {
			if _, derr := hex.Decode(wantTraceRaw[:], []byte(flt.TraceID)); derr == nil {
				wantTraceIsRaw = true
			}
		}
	}
	var wantSpanRaw [8]byte
	wantSpanIsRaw := false
	if flt.SpanID != "" {
		if hot.spans.allEmpty {
			return nil, nil
		}
		if isLowerHexLen(string(flt.SpanID), 16) {
			if _, derr := hex.Decode(wantSpanRaw[:], []byte(flt.SpanID)); derr == nil {
				wantSpanIsRaw = true
			}
		}
	}

	// Step 2: Evaluate ALL hot predicates in query order.
	hasHotFilter := flt.HasRange || flt.RecordID != 0 || len(flt.Services) > 0 || flt.Instance != "" ||
		flt.LevelMin != 0 || flt.TraceID != "" || flt.SpanID != "" || flt.HasAfter

	hotPass := func(i int) bool {
		if flt.RecordID != 0 && kernel.RecordID(hot.ids[i]) != flt.RecordID {
			return false
		}
		if flt.HasRange && !flt.Range.Contains(hot.ts[i]) {
			return false
		}
		if flt.LevelMin != 0 && kernel.Level(hot.levels[i]) < flt.LevelMin {
			return false
		}
		if svcAllowed != nil && !svcAllowed[hot.services.rowIdx(i)] {
			return false
		}
		if wantInstIdx >= 0 && hot.insts.rowIdx(i) != wantInstIdx {
			return false
		}
		if flt.TraceID != "" && !hot.traces.equals(i, string(flt.TraceID), wantTraceRaw[:], wantTraceIsRaw) {
			return false
		}
		if flt.SpanID != "" && !hot.spans.equals(i, string(flt.SpanID), wantSpanRaw[:], wantSpanIsRaw) {
			return false
		}
		if flt.HasAfter {
			ts := hot.ts[i]
			id := kernel.RecordID(hot.ids[i])
			if flt.Desc {
				if ts > flt.AfterTsUS || (ts == flt.AfterTsUS && id >= flt.AfterID) {
					return false
				}
			} else {
				if ts < flt.AfterTsUS || (ts == flt.AfterTsUS && id <= flt.AfterID) {
					return false
				}
			}
		}
		return true
	}

	var matched []int
	canCapEarly := flt.MaxRows > 0 && flt.Keywords == nil
	scanDesc := flt.Desc && (flt.MaxRows > 0)
	if !hasHotFilter && !canCapEarly && !scanDesc {
		// Unfiltered full block decode (e.g. ReadLogBlocks) or uncapped keyword scan.
		matched = make([]int, nRows)
		for i := 0; i < nRows; i++ {
			matched[i] = i
		}
	} else {
		capHint := nRows
		if flt.MaxRows > 0 && flt.MaxRows < capHint {
			capHint = flt.MaxRows
		}
		matched = make([]int, 0, capHint)
		var prevID int64
		havePrev := false
		distinctCount := 0
		if scanDesc {
			for i := nRows - 1; i >= 0; i-- {
				if hasHotFilter && !hotPass(i) {
					continue
				}
				matched = append(matched, i)
				if canCapEarly {
					if !havePrev || hot.ids[i] != prevID {
						prevID = hot.ids[i]
						havePrev = true
						distinctCount++
					}
					if distinctCount >= flt.MaxRows {
						break
					}
				}
			}
		} else {
			for i := 0; i < nRows; i++ {
				if hasHotFilter && !hotPass(i) {
					continue
				}
				matched = append(matched, i)
				if canCapEarly {
					if !havePrev || hot.ids[i] != prevID {
						prevID = hot.ids[i]
						havePrev = true
						distinctCount++
					}
					if distinctCount >= flt.MaxRows {
						break
					}
				}
			}
		}
	}
	if len(matched) == 0 {
		return nil, nil // Zero hot matches: skip BOTH text and cold decompression!
	}

	// Step 3: Decompress & decode text column group.
	txtRaw, err := zstdDecodeAll(txtF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	txt, err := decodeLogText(txtRaw, nRows)
	if err != nil {
		return nil, err
	}

	// Step 4: Evaluate KeywordQuery with zero-allocation byte scanning.
	if flt.Keywords != nil {
		kept := matched[:0]
		var prevID int64
		havePrev := false
		distinctCount := 0
		for _, i := range matched {
			if flt.Keywords.MatchBytes(txt.msgBytes(i), txt.errTypeBytes(i), txt.errMsgBytes(i)) {
				kept = append(kept, i)
				if flt.MaxRows > 0 {
					if !havePrev || hot.ids[i] != prevID {
						prevID = hot.ids[i]
						havePrev = true
						distinctCount++
					}
					if distinctCount >= flt.MaxRows {
						break
					}
				}
			}
		}
		matched = kept
		if len(matched) == 0 {
			return nil, nil // Zero keyword matches: skip cold decompression!
		}
	}

	// Step 5: Late materialization — decompress cold column ONLY for matched rows.
	cldRaw, err := zstdDecodeAll(cldF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	cld, err := decodeLogCold(cldRaw, nRows)
	if err != nil {
		return nil, err
	}

	// Restore ascending file order when scanDesc collected matches in reverse.
	if scanDesc && len(matched) > 1 {
		for l, r := 0, len(matched)-1; l < r; l, r = l+1, r-1 {
			matched[l], matched[r] = matched[r], matched[l]
		}
	}

	out := make([]logdomain.LogRecord, len(matched))
	for k, i := range matched {
		rec := &out[k]
		rec.ID = kernel.RecordID(hot.ids[i])
		rec.TsUS = hot.ts[i]
		rec.RecvUS = hot.recvs[i]
		rec.Level = kernel.Level(hot.levels[i])
		rec.Service = hot.services.at(i)
		rec.Instance = hot.insts.at(i)
		rec.TraceID = kernel.TraceID(hot.traces.stringAt(i))
		rec.SpanID = kernel.SpanID(hot.spans.stringAt(i))
		rec.Logger = cld.loggers.at(i)
		rec.Thread = cld.threads.at(i)
		rec.Caller = cld.callers.at(i)
		rec.Msg = string(txt.msgBytes(i))
		rec.Flags = kernel.Flags(hot.flags[i])
		if txt.hasErr != nil && txt.errIdx[i] >= 0 {
			rec.Error = &logdomain.ErrorInfo{
				Type:    string(txt.errTypeBytes(i)),
				Message: string(txt.errMsgBytes(i)),
				Stack:   string(cld.stacks.at(i)),
			}
		}
		if fb := cld.fields.at(i); len(fb) > 0 {
			fields, jerr := unmarshalFlatMap(fb)
			if jerr != nil {
				return nil, fmt.Errorf("%w: log fields json: %v", ErrCorrupt, jerr)
			}
			rec.Fields = fields
		}
	}
	return out, nil
}

// decodeRawLogBlock decodes all rows of a verified v2 log block into RawLogRow
// without parsing Fields JSON (used by Compactor streaming merge).
func decodeRawLogBlock(payload []byte, nRows int) ([]RawLogRow, error) {
	if nRows == 0 {
		return nil, nil
	}
	hotF, txtF, cldF, err := splitLogFrames(payload)
	if err != nil {
		return nil, err
	}
	hotRaw, err := zstdDecodeAll(hotF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	hot, err := decodeLogHot(hotRaw, nRows)
	if err != nil {
		return nil, err
	}
	txtRaw, err := zstdDecodeAll(txtF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	txt, err := decodeLogText(txtRaw, nRows)
	if err != nil {
		return nil, err
	}
	cldRaw, err := zstdDecodeAll(cldF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	cld, err := decodeLogCold(cldRaw, nRows)
	if err != nil {
		return nil, err
	}
	out := make([]RawLogRow, nRows)
	for i := 0; i < nRows; i++ {
		r := &out[i]
		r.ID = kernel.RecordID(hot.ids[i])
		r.TsUS = hot.ts[i]
		r.RecvUS = hot.recvs[i]
		r.Level = kernel.Level(hot.levels[i])
		r.Service = hot.services.at(i)
		r.Instance = hot.insts.at(i)
		r.TraceID = kernel.TraceID(hot.traces.stringAt(i))
		r.SpanID = kernel.SpanID(hot.spans.stringAt(i))
		r.Logger = cld.loggers.at(i)
		r.Thread = cld.threads.at(i)
		r.Caller = cld.callers.at(i)
		r.Msg = string(txt.msgBytes(i))
		r.Flags = kernel.Flags(hot.flags[i])
		if txt.hasErr != nil && txt.errIdx[i] >= 0 {
			r.HasError = true
			r.ErrType = string(txt.errTypeBytes(i))
			r.ErrMessage = string(txt.errMsgBytes(i))
			r.ErrStack = string(cld.stacks.at(i))
		}
		if fb := cld.fields.at(i); len(fb) > 0 {
			cp := make([]byte, len(fb))
			copy(cp, fb)
			r.FieldsJSON = cp
		}
	}
	return out, nil
}

// ---------------------------------------------------------------------------
// Span block encoding & decoding
// ---------------------------------------------------------------------------

type spanBlockScratch struct {
	hotBuf  []byte
	coldBuf []byte
	compHot []byte
	compCld []byte
	starts  []int64
	recvs   []int64
	svcDict dictEncoder
	insDict dictEncoder
	namDict dictEncoder
}

func encodeSpanBlock(rows []RawSpanRow, zstdLevel int, sc *spanBlockScratch) (payload []byte, instances []string, err error) {
	n := len(rows)
	if n == 0 {
		return nil, nil, fmt.Errorf("%w: empty span block", ErrCorrupt)
	}
	if sc == nil {
		sc = &spanBlockScratch{}
	}
	if cap(sc.starts) < n {
		sc.starts = make([]int64, n)
		sc.recvs = make([]int64, n)
	} else {
		sc.starts = sc.starts[:n]
		sc.recvs = sc.recvs[:n]
	}
	sc.svcDict.reset(n)
	sc.insDict.reset(n)
	sc.namDict.reset(n)
	for i := range rows {
		r := &rows[i]
		sc.starts[i] = r.StartUS
		sc.recvs[i] = r.RecvUS
		sc.svcDict.add(r.Service)
		sc.insDict.add(r.Instance)
		sc.namDict.add(r.Name)
	}
	nonEmptyIns := 0
	for _, v := range sc.insDict.vals {
		if v != "" {
			nonEmptyIns++
		}
	}
	if nonEmptyIns > 0 && nonEmptyIns <= maxBlockInstances {
		instances = make([]string, 0, nonEmptyIns)
		for _, v := range sc.insDict.vals {
			if v != "" {
				instances = append(instances, v)
			}
		}
		sort.Strings(instances)
	}

	hot := sc.hotBuf[:0]
	hot = appendDeltaVarints(hot, sc.starts)
	for i := range rows {
		hot = binary.AppendVarint(hot, rows[i].DurationUS)
	}
	hot = appendDeltaVarints(hot, sc.recvs)
	for i := range rows {
		hot = append(hot, byte(rows[i].Kind))
	}
	for i := range rows {
		hot = append(hot, byte(rows[i].Status))
	}
	for i := range rows {
		hot = binary.AppendUvarint(hot, uint64(rows[i].Flags))
	}
	hot = sc.svcDict.appendEncoded(hot)
	hot = sc.insDict.appendEncoded(hot)
	hot = appendHexIDCol(hot, n, 16, func(i int) string { return string(rows[i].TraceID) })
	hot = appendHexIDCol(hot, n, 8, func(i int) string { return string(rows[i].SpanID) })
	hot = appendHexIDCol(hot, n, 8, func(i int) string { return string(rows[i].ParentSpanID) })
	sc.hotBuf = hot

	cld := sc.coldBuf[:0]
	cld = sc.namDict.appendEncoded(cld)
	cld = appendSparseBytesCol(cld, n, func(i int) []byte {
		if rows[i].StatusMessage == "" {
			return nil
		}
		return []byte(rows[i].StatusMessage)
	})
	cld = appendSparseBytesCol(cld, n, func(i int) []byte { return rows[i].AttrsJSON })
	sc.coldBuf = cld

	enc, err := getZstdEncoder(zstdLevel)
	if err != nil {
		return nil, nil, err
	}
	defer putZstdEncoder(zstdLevel, enc)

	sc.compHot = enc.EncodeAll(hot, sc.compHot[:0])
	sc.compCld = enc.EncodeAll(cld, sc.compCld[:0])

	totalLen := spanBlockFrameHeaderSize + len(sc.compHot) + len(sc.compCld)
	if int64(totalLen) > MaxBlockCompBytes {
		return nil, nil, fmt.Errorf("%w: compressed span block larger than %d bytes", ErrCorrupt, MaxBlockCompBytes)
	}
	payload = make([]byte, totalLen)
	binary.LittleEndian.PutUint32(payload[0:4], uint32(len(sc.compHot)))
	binary.LittleEndian.PutUint32(payload[4:8], uint32(len(sc.compCld)))
	off := spanBlockFrameHeaderSize
	off += copy(payload[off:], sc.compHot)
	copy(payload[off:], sc.compCld)
	return payload, instances, nil
}

// SpanRowFilter pushes predicates into span block decoding.
type SpanRowFilter struct {
	HasRange bool
	Range    kernel.TimeRange
	TraceID  kernel.TraceID
}

type spanHotCols struct {
	starts   []int64
	durs     []int64
	recvs    []int64
	kinds    []byte
	statuses []byte
	flags    []uint16
	services decodedDict
	insts    decodedDict
	traces   decodedHexIDCol
	spans    decodedHexIDCol
	parents  decodedHexIDCol
}

func decodeSpanHot(raw []byte, nRows int) (spanHotCols, error) {
	pos := 0
	starts, pos, err := readDeltaVarints(raw, pos, nRows)
	if err != nil {
		return spanHotCols{}, err
	}
	durs := make([]int64, nRows)
	for i := 0; i < nRows; i++ {
		v, m := binary.Varint(raw[pos:])
		if m <= 0 {
			return spanHotCols{}, fmt.Errorf("%w: truncated span duration", ErrCorrupt)
		}
		pos += m
		durs[i] = v
	}
	recvs, pos, err := readDeltaVarints(raw, pos, nRows)
	if err != nil {
		return spanHotCols{}, err
	}
	if nRows*2 > len(raw)-pos {
		return spanHotCols{}, fmt.Errorf("%w: truncated span kind/status", ErrCorrupt)
	}
	kinds := raw[pos : pos+nRows]
	pos += nRows
	statuses := raw[pos : pos+nRows]
	pos += nRows
	flags := make([]uint16, nRows)
	for i := 0; i < nRows; i++ {
		v, m := binary.Uvarint(raw[pos:])
		if m <= 0 || v > 0xFFFF {
			return spanHotCols{}, fmt.Errorf("%w: invalid span flags", ErrCorrupt)
		}
		pos += m
		flags[i] = uint16(v)
	}
	services, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return spanHotCols{}, err
	}
	insts, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return spanHotCols{}, err
	}
	traces, pos, err := readHexIDCol(raw, pos, nRows, 16)
	if err != nil {
		return spanHotCols{}, err
	}
	spans, pos, err := readHexIDCol(raw, pos, nRows, 8)
	if err != nil {
		return spanHotCols{}, err
	}
	parents, pos, err := readHexIDCol(raw, pos, nRows, 8)
	if err != nil {
		return spanHotCols{}, err
	}
	if pos != len(raw) {
		return spanHotCols{}, fmt.Errorf("%w: trailing span hot bytes (%d)", ErrCorrupt, len(raw)-pos)
	}
	return spanHotCols{
		starts: starts, durs: durs, recvs: recvs, kinds: kinds, statuses: statuses,
		flags: flags, services: services, insts: insts, traces: traces, spans: spans, parents: parents,
	}, nil
}

type spanColdCols struct {
	names      decodedDict
	statusMsgs decodedSparseCol
	attrs      decodedSparseCol
}

func decodeSpanCold(raw []byte, nRows int) (spanColdCols, error) {
	pos := 0
	names, pos, err := readDictCol(raw, pos, nRows)
	if err != nil {
		return spanColdCols{}, err
	}
	statusMsgs, pos, err := readSparseBytesCol(raw, pos, nRows)
	if err != nil {
		return spanColdCols{}, err
	}
	attrs, pos, err := readSparseBytesCol(raw, pos, nRows)
	if err != nil {
		return spanColdCols{}, err
	}
	if pos != len(raw) {
		return spanColdCols{}, fmt.Errorf("%w: trailing span cold bytes (%d)", ErrCorrupt, len(raw)-pos)
	}
	return spanColdCols{names: names, statusMsgs: statusMsgs, attrs: attrs}, nil
}

func splitSpanFrames(payload []byte) (hotF, cldF []byte, err error) {
	if len(payload) < spanBlockFrameHeaderSize {
		return nil, nil, fmt.Errorf("%w: truncated span block frame header", ErrCorrupt)
	}
	hotLen := int(binary.LittleEndian.Uint32(payload[0:4]))
	cldLen := int(binary.LittleEndian.Uint32(payload[4:8]))
	if int64(spanBlockFrameHeaderSize)+int64(hotLen)+int64(cldLen) != int64(len(payload)) {
		return nil, nil, fmt.Errorf("%w: span block frame lengths mismatch", ErrCorrupt)
	}
	off := spanBlockFrameHeaderSize
	hotF = payload[off : off+hotLen]
	off += hotLen
	cldF = payload[off : off+cldLen]
	return hotF, cldF, nil
}

func decodeSpanBlockFiltered(payload []byte, nRows int, flt SpanRowFilter) ([]tracingdomain.Span, error) {
	if nRows == 0 {
		return nil, nil
	}
	hotF, cldF, err := splitSpanFrames(payload)
	if err != nil {
		return nil, err
	}
	hotRaw, err := zstdDecodeAll(hotF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	hot, err := decodeSpanHot(hotRaw, nRows)
	if err != nil {
		return nil, err
	}

	var wantTraceRaw [16]byte
	wantTraceIsRaw := false
	if flt.TraceID != "" {
		if hot.traces.allEmpty {
			return nil, nil
		}
		if isLowerHexLen(string(flt.TraceID), 32) {
			if _, derr := hex.Decode(wantTraceRaw[:], []byte(flt.TraceID)); derr == nil {
				wantTraceIsRaw = true
			}
		}
	}

	hasFilter := flt.HasRange || flt.TraceID != ""
	var matched []int
	if !hasFilter {
		matched = make([]int, nRows)
		for i := 0; i < nRows; i++ {
			matched[i] = i
		}
	} else {
		matched = make([]int, 0, 16)
		for i := 0; i < nRows; i++ {
			if flt.HasRange && !flt.Range.Contains(hot.starts[i]) {
				continue
			}
			if flt.TraceID != "" && !hot.traces.equals(i, string(flt.TraceID), wantTraceRaw[:], wantTraceIsRaw) {
				continue
			}
			matched = append(matched, i)
		}
	}
	if len(matched) == 0 {
		return nil, nil
	}

	cldRaw, err := zstdDecodeAll(cldF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	cld, err := decodeSpanCold(cldRaw, nRows)
	if err != nil {
		return nil, err
	}

	out := make([]tracingdomain.Span, len(matched))
	for k, i := range matched {
		sp := &out[k]
		sp.TraceID = kernel.TraceID(hot.traces.stringAt(i))
		sp.SpanID = kernel.SpanID(hot.spans.stringAt(i))
		sp.ParentSpanID = kernel.SpanID(hot.parents.stringAt(i))
		sp.Service = hot.services.at(i)
		sp.Instance = hot.insts.at(i)
		sp.Name = cld.names.at(i)
		sp.Kind = tracingdomain.SpanKind(hot.kinds[i])
		sp.StartUS = hot.starts[i]
		sp.DurationUS = hot.durs[i]
		sp.Status = tracingdomain.SpanStatus(hot.statuses[i])
		sp.StatusMessage = string(cld.statusMsgs.at(i))
		sp.RecvUS = hot.recvs[i]
		sp.Flags = kernel.Flags(hot.flags[i])
		if ab := cld.attrs.at(i); len(ab) > 0 {
			var attrs map[string]any
			if jerr := unmarshalFlatMapInto(ab, &attrs); jerr != nil {
				return nil, fmt.Errorf("%w: span attrs json: %v", ErrCorrupt, jerr)
			}
			sp.Attrs = attrs
		}
	}
	return out, nil
}

func decodeRawSpanBlock(payload []byte, nRows int) ([]RawSpanRow, error) {
	if nRows == 0 {
		return nil, nil
	}
	hotF, cldF, err := splitSpanFrames(payload)
	if err != nil {
		return nil, err
	}
	hotRaw, err := zstdDecodeAll(hotF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	hot, err := decodeSpanHot(hotRaw, nRows)
	if err != nil {
		return nil, err
	}
	cldRaw, err := zstdDecodeAll(cldF, nil, MaxBlockRawBytes)
	if err != nil {
		return nil, err
	}
	cld, err := decodeSpanCold(cldRaw, nRows)
	if err != nil {
		return nil, err
	}
	out := make([]RawSpanRow, nRows)
	for i := 0; i < nRows; i++ {
		r := &out[i]
		r.TraceID = kernel.TraceID(hot.traces.stringAt(i))
		r.SpanID = kernel.SpanID(hot.spans.stringAt(i))
		r.ParentSpanID = kernel.SpanID(hot.parents.stringAt(i))
		r.Service = hot.services.at(i)
		r.Instance = hot.insts.at(i)
		r.Name = cld.names.at(i)
		r.Kind = tracingdomain.SpanKind(hot.kinds[i])
		r.StartUS = hot.starts[i]
		r.DurationUS = hot.durs[i]
		r.Status = tracingdomain.SpanStatus(hot.statuses[i])
		r.StatusMessage = string(cld.statusMsgs.at(i))
		r.RecvUS = hot.recvs[i]
		r.Flags = kernel.Flags(hot.flags[i])
		if ab := cld.attrs.at(i); len(ab) > 0 {
			cp := make([]byte, len(ab))
			copy(cp, ab)
			r.AttrsJSON = cp
		}
	}
	return out, nil
}
