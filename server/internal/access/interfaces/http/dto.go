package http

import (
	"bytes"
	"encoding/json"
	"strconv"

	"github.com/wyeye/goLogs/server/internal/access/application"
	"github.com/wyeye/goLogs/server/internal/access/domain"
)

// Response shapes. They mirror web/src/api/types.ts exactly; ids are decimal
// strings (JavaScript cannot represent int64), times are epoch microseconds.

type appListResponse struct {
	Items []appJSON `json:"items"`
}

type appJSON struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description,omitempty"`
	Status      string    `json:"status"`
	Quota       quotaJSON `json:"quota"`
	CreatedUS   int64     `json:"created_us"`
	Keys        []keyJSON `json:"keys"`
}

type quotaJSON struct {
	DailyBytes *int64 `json:"daily_bytes"`
	RateBps    *int64 `json:"rate_bps"`
}

type keyJSON struct {
	ID         string `json:"id"`
	AppID      string `json:"app_id"`
	Prefix     string `json:"prefix"`
	Status     string `json:"status"`
	ExpiresUS  *int64 `json:"expires_us"`
	CreatedUS  int64  `json:"created_us"`
	RevokedUS  *int64 `json:"revoked_us,omitempty"`
	LastUsedUS *int64 `json:"last_used_us,omitempty"`
}

type createKeyResponse struct {
	Key       keyJSON `json:"key"`
	Plaintext string  `json:"plaintext"`
}

type levelRangeJSON struct {
	Min string `json:"min"`
	Max string `json:"max"`
}

type ruleJSON struct {
	ID         string         `json:"id,omitempty"`
	Priority   int            `json:"priority"`
	Service    string         `json:"service,omitempty"`
	LevelRange levelRangeJSON `json:"level_range"`
	Action     string         `json:"action"`
	RatioPPM   *int           `json:"ratio_ppm,omitempty"`
	// Enabled is only emitted when a rule is disabled: the UI contract
	// (web/src/api/types.ts) has no enabled flag and every rule created through
	// the console is enabled.
	Enabled *bool `json:"enabled,omitempty"`
}

type rulesResponse struct {
	Rules []ruleJSON `json:"rules"`
}

// toAppJSON converts an aggregate into the UI shape.
func toAppJSON(app domain.Application) appJSON {
	keys := make([]keyJSON, 0, len(app.Keys))
	for _, k := range app.Keys {
		keys = append(keys, toKeyJSON(k))
	}
	return appJSON{
		ID:          strconv.FormatInt(app.ID, 10),
		Name:        app.Name,
		Description: app.Description,
		Status:      app.Status.String(),
		Quota:       quotaJSON{DailyBytes: app.QuotaDailyBytes, RateBps: app.RateLimitBps},
		CreatedUS:   app.CreatedUS,
		Keys:        keys,
	}
}

// toKeyJSON converts one key. The hash never leaves the server.
func toKeyJSON(k domain.ApiKey) keyJSON {
	return keyJSON{
		ID:         strconv.FormatInt(k.ID, 10),
		AppID:      strconv.FormatInt(k.AppID, 10),
		Prefix:     k.Prefix,
		Status:     k.Status.String(),
		ExpiresUS:  k.ExpiresUS,
		CreatedUS:  k.CreatedUS,
		RevokedUS:  k.RevokedUS,
		LastUsedUS: k.LastUsedUS,
	}
}

// toRulesResponse converts domain rules into the UI shape.
func toRulesResponse(rules []domain.SamplingRule) rulesResponse {
	out := make([]ruleJSON, 0, len(rules))
	for _, r := range rules {
		rj := ruleJSON{
			ID:         strconv.FormatInt(r.ID, 10),
			Priority:   r.Priority,
			Service:    r.Service,
			LevelRange: levelRangeJSON{Min: r.LevelMin.String(), Max: r.LevelMax.String()},
			Action:     r.Action.String(),
			RatioPPM:   r.RatioPPM,
		}
		if !r.Enabled {
			disabled := false
			rj.Enabled = &disabled
		}
		out = append(out, rj)
	}
	return rulesResponse{Rules: out}
}

// Request shapes.

type createAppRequest struct {
	Name        string     `json:"name"`
	Description string     `json:"description"`
	Status      string     `json:"status"`
	Quota       *quotaJSON `json:"quota"`
}

type patchAppRequest struct {
	Name        *string         `json:"name"`
	Description *string         `json:"description"`
	Status      *string         `json:"status"`
	Quota       json.RawMessage `json:"quota"`
}

type issueKeyRequest struct {
	Env       string `json:"env"`
	ExpiresUS *int64 `json:"expires_us"`
}

type ruleInput struct {
	ID         string           `json:"id"`
	Priority   int              `json:"priority"`
	Service    string           `json:"service"`
	LevelRange *levelRangeInput `json:"level_range"`
	Action     string           `json:"action"`
	RatioPPM   *int             `json:"ratio_ppm"`
	Enabled    *bool            `json:"enabled"`
}

type levelRangeInput struct {
	Min string `json:"min"`
	Max string `json:"max"`
}

type putRulesRequest struct {
	Rules []ruleInput `json:"rules"`
}

// patchInput turns a PATCH body into a partial update. A missing field means "no
// change"; an explicit {"quota": null} means "both quotas unlimited", matching
// the Web UI mock.
func patchInput(req *patchAppRequest) (application.UpdateApplicationInput, error) {
	var in application.UpdateApplicationInput
	in.Name = req.Name
	in.Description = req.Description
	if req.Status != nil {
		status, ok := domain.ParseStatus(*req.Status)
		if !ok {
			return in, &paramError{message: "status must be ACTIVE or DISABLED"}
		}
		in.Status = &status
	}
	if len(req.Quota) > 0 {
		if bytes.Equal(bytes.TrimSpace(req.Quota), []byte("null")) {
			in.Quota = &application.Quota{}
			return in, nil
		}
		var q quotaJSON
		if err := decodeStrict(req.Quota, &q); err != nil {
			return in, &paramError{message: "invalid quota object: " + err.Error()}
		}
		in.Quota = &application.Quota{DailyBytes: q.DailyBytes, RateBps: q.RateBps}
	}
	return in, nil
}
