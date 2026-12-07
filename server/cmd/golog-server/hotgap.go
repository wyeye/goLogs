package main

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/wyeye/goLogs/server/internal/logging/application/indexer"
	"github.com/wyeye/goLogs/server/internal/platform/buffer"
)

// hotGapPrefix is the sys_meta key prefix of the hot-gap markers: one marker per
// interval of rows the hot indexer skipped because a day table stayed missing
// (K-01). `golog-server backfill-hot --gaps` replays and removes them.
const hotGapPrefix = "hot_gap:"

// hotGap is the JSON value of a marker.
type hotGap struct {
	Kind      string `json:"kind"`
	Partition int    `json:"partition"`
	Rows      int    `json:"rows"`
	FromUS    int64  `json:"from_us"`
	ToUS      int64  `json:"to_us"`
	Table     string `json:"table,omitempty"`
	AtUS      int64  `json:"at_us"`
}

// recordHotGap is the indexer's OnSkipped hook: it counts the skipped rows and
// persists the interval so it survives a restart and can be backfilled.
func (a *App) recordHotGap(g indexer.SkippedGap) {
	kind := "log"
	if g.Kind == buffer.KindSpan {
		kind = "span"
	}
	a.metrics.ObserveHotIndexerSkipped(kind, g.Rows)
	val := hotGap{Kind: kind, Partition: g.Partition, Rows: g.Rows, FromUS: g.FromUS, ToUS: g.ToUS, AtUS: time.Now().UnixMicro()}
	if g.MissingErr != nil {
		val.Table = g.MissingErr.Error()
	}
	raw, err := json.Marshal(val)
	if err != nil {
		return
	}
	key := fmt.Sprintf("%s%s:%d:%d", hotGapPrefix, kind, g.Partition, g.FromUS)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// A later skip of the same partition/start extends the stored interval.
	if _, err := a.db.ExecContext(ctx,
		"INSERT INTO sys_meta (meta_key, meta_value, updated_us) VALUES (?, ?, ?) "+
			"ON DUPLICATE KEY UPDATE meta_value = VALUES(meta_value), updated_us = VALUES(updated_us)",
		key, string(raw), time.Now().UnixMicro()); err != nil {
		a.log.Error("could not record the hot gap marker; backfill it by hand",
			"key", key, "from_us", g.FromUS, "to_us", g.ToUS, "error", err)
	}
}
