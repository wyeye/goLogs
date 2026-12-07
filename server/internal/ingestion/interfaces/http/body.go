// Package httpapi serves the native ingest endpoints of the Collector
// (docs/protocol.md §1): POST /api/v1/ingest/logs and /api/v1/ingest/spans with
// Bearer authentication, optional gzip and the protocol size limits.
package httpapi

import (
	"bytes"
	"compress/gzip"
	"io"
	"net/http"
	"strings"

	"github.com/wyeye/goLogs/server/internal/ingestion/domain"
)

// ReadBody reads the request body and, when Content-Encoding is gzip,
// decompresses it. Both the compressed (4 MiB) and the decompressed (16 MiB)
// limits of docs/protocol.md §1.1 are enforced while streaming, so a zip bomb
// stops after MaxDecompressedBytes bytes instead of exhausting memory.
func ReadBody(r *http.Request, lim domain.Limits) ([]byte, *domain.ProtocolError) {
	return ReadBodyAdmitted(r, lim, nil, 0)
}

// GrowFunc reserves extra more bytes of the collector's in-flight budget; a
// non-nil error (429 backpressure) stops the read.
type GrowFunc func(extra int64) *domain.ProtocolError

// decompressChunk is the granularity at which the decompressed size is charged.
const decompressChunk = 256 << 10

// ReadBodyAdmitted is ReadBody for requests that hold an admission ticket: the
// first prepaidDecompressed decompressed bytes were already reserved up front
// (from the Content-Length estimate), and every further decompressed byte is
// charged through grow while it is read (K-02). A body that compresses far
// better than the estimate therefore cannot use more memory than it paid for.
func ReadBodyAdmitted(r *http.Request, lim domain.Limits, grow GrowFunc, prepaidDecompressed int64) ([]byte, *domain.ProtocolError) {
	lim = lim.WithDefaults()

	encoding := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Encoding")))
	switch encoding {
	case "", "identity":
	case "gzip":
	default:
		return nil, domain.NewProtocolError(http.StatusUnsupportedMediaType, domain.CodeUnsupportedEncoding,
			"unsupported Content-Encoding %q (want gzip or identity)", encoding)
	}

	if r.ContentLength > lim.MaxCompressedBytes {
		return nil, domain.TooLarge(domain.CodePayloadTooLarge,
			"compressed body is %d bytes, limit is %d", r.ContentLength, lim.MaxCompressedBytes)
	}

	compressed, perr := readLimited(r.Body, lim.MaxCompressedBytes, "compressed")
	if perr != nil {
		return nil, perr
	}

	if encoding != "gzip" {
		if int64(len(compressed)) > lim.MaxDecompressedBytes {
			return nil, domain.TooLarge(domain.CodePayloadTooLarge,
				"body is %d bytes, limit is %d", len(compressed), lim.MaxDecompressedBytes)
		}
		return compressed, nil
	}

	zr, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, domain.BadRequest(domain.CodeInvalidEncoding, "invalid gzip body: %v", err)
	}
	defer func() { _ = zr.Close() }()
	plain, perr := readLimitedCharged(zr, lim.MaxDecompressedBytes, "decompressed", grow, prepaidDecompressed)
	if perr != nil {
		return nil, perr
	}
	return plain, nil
}

// readLimitedCharged is readLimited that calls grow whenever more than the
// already paid-for bytes have been read.
func readLimitedCharged(r io.Reader, max int64, kind string, grow GrowFunc, prepaid int64) ([]byte, *domain.ProtocolError) {
	if grow == nil {
		return readLimited(r, max, kind)
	}
	if max <= 0 {
		return nil, nil
	}
	var out bytes.Buffer
	chunk := make([]byte, 32<<10)
	paid := prepaid
	lr := io.LimitReader(r, max+1)
	for {
		n, err := lr.Read(chunk)
		if n > 0 {
			out.Write(chunk[:n])
			if int64(out.Len()) > max {
				return nil, domain.TooLarge(domain.CodePayloadTooLarge, "%s body exceeds %d bytes", kind, max)
			}
			if int64(out.Len()) > paid {
				extra := int64(out.Len()) - paid
				if extra < decompressChunk {
					extra = decompressChunk
				}
				if perr := grow(extra); perr != nil {
					return nil, perr
				}
				paid += extra
			}
		}
		if err == io.EOF {
			return out.Bytes(), nil
		}
		if err != nil {
			return nil, domain.BadRequest(domain.CodeInvalidEncoding, "reading %s body: %v", kind, err)
		}
	}
}

// readLimited reads at most max bytes and reports a 413 when the input is longer.
func readLimited(r io.Reader, max int64, kind string) ([]byte, *domain.ProtocolError) {
	if max <= 0 {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(r, max+1))
	if err != nil {
		return nil, domain.BadRequest(domain.CodeInvalidEncoding, "reading %s body: %v", kind, err)
	}
	if int64(len(data)) > max {
		return nil, domain.TooLarge(domain.CodePayloadTooLarge,
			"%s body exceeds %d bytes", kind, max)
	}
	return data, nil
}
