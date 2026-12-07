package domain

// Limits are the quantitative protocol limits of docs/protocol.md §1.1, §2 and
// §3. A zero Limits means "use the protocol defaults" (see DefaultLimits).
type Limits struct {
	// MaxCompressedBytes is the maximum size of the (optionally gzipped)
	// request body: 4 MiB. Larger requests get 413.
	MaxCompressedBytes int64
	// MaxDecompressedBytes is the maximum size after decompression: 16 MiB.
	// It is counted while decompressing so a zip bomb is stopped early.
	MaxDecompressedBytes int64
	// MaxRecordsPerBatch is the maximum number of records in one batch
	// (logs or spans): 5000.
	MaxRecordsPerBatch int
	// MaxMsgBytes truncates msg: 32 KiB.
	MaxMsgBytes int
	// MaxErrorTypeBytes truncates error.type: 255 (log_hot.error_type is
	// VARCHAR(255)). error.message is bounded by MaxMsgBytes.
	MaxErrorTypeBytes int
	// MaxStackBytes truncates error.stack: 32 KiB.
	MaxStackBytes int
	// MaxFields is the maximum number of fields per record: 64.
	MaxFields int
	// MaxFieldsBytes is the maximum serialized size of all fields of a record:
	// 16 KiB. Fields that do not fit are dropped.
	MaxFieldsBytes int
	// MaxFieldNameBytes drops fields with a longer key: 64 characters.
	MaxFieldNameBytes int
	// MaxLoggerBytes truncates logger: 255.
	MaxLoggerBytes int
	// MaxThreadBytes truncates thread: 128.
	MaxThreadBytes int
	// MaxCallerBytes truncates caller: 255.
	MaxCallerBytes int
	// MaxNameBytes is the maximum span name length: 255.
	MaxNameBytes int
	// MaxStatusMessageBytes truncates span status_message: 512.
	MaxStatusMessageBytes int
	// MaxServiceNameBytes is the maximum resource.service length: 128.
	MaxServiceNameBytes int
	// MaxInstanceNameBytes is the maximum resource.instance length: 128.
	MaxInstanceNameBytes int
	// MaxResourceFieldBytes truncates the optional resource fields
	// (version/env/host/lang/sdk): 255.
	MaxResourceFieldBytes int
	// FutureSkewUS is how far an event time may lie in the future before it is
	// corrected to the receive time: 5 minutes.
	FutureSkewUS int64
	// PastSkewUS is how far an event time may lie in the past before it is
	// corrected to the receive time: 24 hours.
	PastSkewUS int64
}

// Protocol defaults (docs/protocol.md §1.1, §2, §3; docs/architecture.md §9).
const (
	DefaultMaxCompressedBytes    int64 = 4 << 20
	DefaultMaxDecompressedBytes  int64 = 16 << 20
	DefaultMaxRecordsPerBatch          = 5000
	DefaultMaxMsgBytes                 = 32 << 10
	DefaultMaxErrorTypeBytes           = 255
	DefaultMaxStackBytes               = 32 << 10
	DefaultMaxFields                   = 64
	DefaultMaxFieldsBytes              = 16 << 10
	DefaultMaxFieldNameBytes           = 64
	DefaultMaxLoggerBytes              = 255
	DefaultMaxThreadBytes              = 128
	DefaultMaxCallerBytes              = 255
	DefaultMaxNameBytes                = 255
	DefaultMaxStatusMessageBytes       = 512
	DefaultMaxServiceNameBytes         = 128
	DefaultMaxInstanceNameBytes        = 128
	DefaultMaxResourceFieldBytes       = 255
	DefaultFutureSkewUS          int64 = 5 * 60 * 1_000_000
	DefaultPastSkewUS            int64 = 24 * 60 * 60 * 1_000_000
)

// DefaultLimits returns the protocol limits of docs/protocol.md §1.1.
func DefaultLimits() Limits {
	return Limits{
		MaxCompressedBytes:    DefaultMaxCompressedBytes,
		MaxDecompressedBytes:  DefaultMaxDecompressedBytes,
		MaxRecordsPerBatch:    DefaultMaxRecordsPerBatch,
		MaxMsgBytes:           DefaultMaxMsgBytes,
		MaxErrorTypeBytes:     DefaultMaxErrorTypeBytes,
		MaxStackBytes:         DefaultMaxStackBytes,
		MaxFields:             DefaultMaxFields,
		MaxFieldsBytes:        DefaultMaxFieldsBytes,
		MaxFieldNameBytes:     DefaultMaxFieldNameBytes,
		MaxLoggerBytes:        DefaultMaxLoggerBytes,
		MaxThreadBytes:        DefaultMaxThreadBytes,
		MaxCallerBytes:        DefaultMaxCallerBytes,
		MaxNameBytes:          DefaultMaxNameBytes,
		MaxStatusMessageBytes: DefaultMaxStatusMessageBytes,
		MaxServiceNameBytes:   DefaultMaxServiceNameBytes,
		MaxInstanceNameBytes:  DefaultMaxInstanceNameBytes,
		MaxResourceFieldBytes: DefaultMaxResourceFieldBytes,
		FutureSkewUS:          DefaultFutureSkewUS,
		PastSkewUS:            DefaultPastSkewUS,
	}
}

// WithDefaults replaces every zero field with its protocol default, so callers
// can override only the limits they care about.
func (l Limits) WithDefaults() Limits {
	d := DefaultLimits()
	if l.MaxCompressedBytes <= 0 {
		l.MaxCompressedBytes = d.MaxCompressedBytes
	}
	if l.MaxDecompressedBytes <= 0 {
		l.MaxDecompressedBytes = d.MaxDecompressedBytes
	}
	if l.MaxRecordsPerBatch <= 0 {
		l.MaxRecordsPerBatch = d.MaxRecordsPerBatch
	}
	if l.MaxMsgBytes <= 0 {
		l.MaxMsgBytes = d.MaxMsgBytes
	}
	if l.MaxErrorTypeBytes <= 0 {
		l.MaxErrorTypeBytes = d.MaxErrorTypeBytes
	}
	if l.MaxStackBytes <= 0 {
		l.MaxStackBytes = d.MaxStackBytes
	}
	if l.MaxFields <= 0 {
		l.MaxFields = d.MaxFields
	}
	if l.MaxFieldsBytes <= 0 {
		l.MaxFieldsBytes = d.MaxFieldsBytes
	}
	if l.MaxFieldNameBytes <= 0 {
		l.MaxFieldNameBytes = d.MaxFieldNameBytes
	}
	if l.MaxLoggerBytes <= 0 {
		l.MaxLoggerBytes = d.MaxLoggerBytes
	}
	if l.MaxThreadBytes <= 0 {
		l.MaxThreadBytes = d.MaxThreadBytes
	}
	if l.MaxCallerBytes <= 0 {
		l.MaxCallerBytes = d.MaxCallerBytes
	}
	if l.MaxNameBytes <= 0 {
		l.MaxNameBytes = d.MaxNameBytes
	}
	if l.MaxStatusMessageBytes <= 0 {
		l.MaxStatusMessageBytes = d.MaxStatusMessageBytes
	}
	if l.MaxServiceNameBytes <= 0 {
		l.MaxServiceNameBytes = d.MaxServiceNameBytes
	}
	if l.MaxInstanceNameBytes <= 0 {
		l.MaxInstanceNameBytes = d.MaxInstanceNameBytes
	}
	if l.MaxResourceFieldBytes <= 0 {
		l.MaxResourceFieldBytes = d.MaxResourceFieldBytes
	}
	if l.FutureSkewUS <= 0 {
		l.FutureSkewUS = d.FutureSkewUS
	}
	if l.PastSkewUS <= 0 {
		l.PastSkewUS = d.PastSkewUS
	}
	return l
}
