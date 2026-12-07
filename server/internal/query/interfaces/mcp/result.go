package mcp

import (
	"encoding/json"
	"strconv"

	"github.com/wyeye/goLogs/server/internal/query/interfaces/queryerror"
)

// truncationHint explains how to shrink an oversized result. It is attached to
// every truncated result next to truncated=true (docs/mcp.md §3).
const truncationHint = "result truncated to query.mcp.max_result_bytes; page with cursor (same filters) or narrow the filters/time window"

// truncationKeys are the arrays that may be cut from the tail, in the order the
// tools use them.
var truncationKeys = []string{"items", "series", "spans"}

// okToolResult renders a successful tool call: the compact JSON text and the
// same object as structuredContent.
func (h *Handler) okToolResult(raw json.RawMessage) *callResult {
	return &callResult{
		Content:           []content{{Type: "text", Text: string(raw)}},
		StructuredContent: raw,
	}
}

// errorToolResult renders a business error exactly like the page error body,
// with isError=true (docs/mcp.md §2). The JSON-RPC layer is untouched.
func (h *Handler) errorToolResult(e *queryerror.Error) *callResult {
	raw := mustMarshal(queryerror.Envelope(e))
	return &callResult{
		Content:           []content{{Type: "text", Text: string(raw)}},
		StructuredContent: raw,
		IsError:           true,
	}
}

// fitResult enforces query.mcp.max_result_bytes. An oversized list result is cut
// from the tail of its array (items/series/spans) and flagged with truncated=true
// and hint; this is the only rewrite the MCP endpoint applies to a page result.
// It returns the (possibly rewritten) JSON and the number of dropped elements.
func (h *Handler) fitResult(raw json.RawMessage) (json.RawMessage, int) {
	max := h.cfg.MaxResultBytes
	if max <= 0 || len(raw) <= max {
		return raw, 0
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return raw, 0
	}
	for _, key := range truncationKeys {
		arrRaw, ok := obj[key]
		if !ok {
			continue
		}
		var list []json.RawMessage
		if json.Unmarshal(arrRaw, &list) != nil {
			continue
		}
		keep := largestFit(obj, key, list, max)
		removed := len(list) - keep
		if removed == 0 {
			// The flags alone push the object over the cap; drop everything and
			// keep the envelope small but honest.
			keep = 0
			removed = len(list)
		}
		obj[key] = mustMarshal(list[:keep])
		obj["truncated"] = json.RawMessage("true")
		obj["hint"] = json.RawMessage(strconv.Quote(truncationHint))
		out := mustMarshal(obj)
		return out, removed
	}
	// No list to cut (get_log, get_trace without spans, get_server_time, ...):
	// flag the result so the agent knows the cap was exceeded, and leave the
	// payload intact because dropping a single record would lose its identity.
	obj["truncated"] = json.RawMessage("true")
	obj["hint"] = json.RawMessage(strconv.Quote(truncationHint))
	return mustMarshal(obj), 0
}

// largestFit returns the largest prefix length of list whose re-marshalled
// object (including the truncated flags) fits max. It assumes list is sorted as
// produced by the query (most relevant first).
func largestFit(obj map[string]json.RawMessage, key string, list []json.RawMessage, max int) int {
	probe := func(n int) int {
		obj[key] = mustMarshal(list[:n])
		obj["truncated"] = json.RawMessage("true")
		obj["hint"] = json.RawMessage(strconv.Quote(truncationHint))
		return len(mustMarshal(obj))
	}
	lo, hi := 0, len(list)
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if probe(mid) <= max {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}
