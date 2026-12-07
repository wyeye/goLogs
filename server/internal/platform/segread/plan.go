package segread

import (
	"sort"

	logdomain "github.com/wyeye/goLogs/server/internal/logging/domain"
	"github.com/wyeye/goLogs/server/internal/logging/infrastructure/glseg"
)

// Segment is one manifest candidate together with its parsed footer and the
// blocks a query still has to read. Blocks is a subset of the footer's block
// table in time order (docs/glseg.md §3.4 step 3).
type Segment struct {
	// Manifest is the chunk_manifest row the segment was found through.
	Manifest logdomain.ChunkManifest
	// Footer is the parsed segment footer (shared with the footer cache, so it
	// must be treated as read-only).
	Footer *glseg.Footer
	// Blocks are the blocks that survived footer-level pruning.
	Blocks []glseg.BlockRef
}

// SegmentID returns the segment id of the candidate.
func (s *Segment) SegmentID() string { return s.Manifest.SegmentID }

// MinTsUS returns the event-time start of the segment.
func (s *Segment) MinTsUS() int64 { return s.Manifest.MinTsUS }

// MaxTsUS returns the event-time end of the segment.
func (s *Segment) MaxTsUS() int64 { return s.Manifest.MaxTsUS }

// Group is a set of segments whose event-time ranges overlap transitively. The
// records of one group must be merged together to produce a correct global
// order; separate groups can be read one after the other, which is what lets
// the cold readers stop early once a page is full
// (docs/architecture.md §4: "按分段时间重叠分组，新→旧逐组 k 路归并").
type Group struct {
	// Segments are the group members, ordered by MinTsUS.
	Segments []*Segment
	// MinTsUS and MaxTsUS bound the group's event-time range.
	MinTsUS int64
	MaxTsUS int64
}

// GroupSegments partitions segs into groups of transitively overlapping event-time
// ranges and returns the groups ordered by MinTsUS ascending (oldest first).
// Segments without surviving blocks are ignored.
func GroupSegments(segs []*Segment) []Group {
	live := make([]*Segment, 0, len(segs))
	for _, s := range segs {
		if s != nil && s.Footer != nil && len(s.Blocks) > 0 {
			live = append(live, s)
		}
	}
	if len(live) == 0 {
		return nil
	}
	sort.SliceStable(live, func(i, j int) bool {
		a, b := live[i].Manifest, live[j].Manifest
		if a.MinTsUS != b.MinTsUS {
			return a.MinTsUS < b.MinTsUS
		}
		if a.MaxTsUS != b.MaxTsUS {
			return a.MaxTsUS < b.MaxTsUS
		}
		return a.SegmentID < b.SegmentID
	})
	groups := make([]Group, 0, 8)
	for _, s := range live {
		if n := len(groups); n > 0 {
			cur := &groups[n-1]
			if s.Manifest.MinTsUS <= cur.MaxTsUS {
				cur.Segments = append(cur.Segments, s)
				if s.Manifest.MaxTsUS > cur.MaxTsUS {
					cur.MaxTsUS = s.Manifest.MaxTsUS
				}
				continue
			}
		}
		groups = append(groups, Group{
			Segments: []*Segment{s},
			MinTsUS:  s.Manifest.MinTsUS,
			MaxTsUS:  s.Manifest.MaxTsUS,
		})
	}
	return groups
}

// Task is one block read of a group.
type Task struct {
	// Segment is the segment the block belongs to.
	Segment *Segment
	// Block is the block to read.
	Block glseg.BlockRef
}

// Bytes returns the compressed size of the block's zstd frame.
func (t Task) Bytes() int64 { return t.Block.CompLen }

// Tasks returns the block reads of the group ordered newest first (desc) or
// oldest first, preserving the time order of each segment's blocks. Readers use
// the order to stop early: once the first Limit+1 rows are known, older blocks
// cannot contribute to the page any more.
func (g Group) Tasks(desc bool) []Task {
	n := 0
	for _, s := range g.Segments {
		n += len(s.Blocks)
	}
	tasks := make([]Task, 0, n)
	for _, s := range g.Segments {
		for _, b := range s.Blocks {
			tasks = append(tasks, Task{Segment: s, Block: b})
		}
	}
	if desc {
		sort.SliceStable(tasks, func(i, j int) bool {
			a, b := tasks[i], tasks[j]
			if a.Block.MaxTsUS != b.Block.MaxTsUS {
				return a.Block.MaxTsUS > b.Block.MaxTsUS
			}
			if a.Block.MinTsUS != b.Block.MinTsUS {
				return a.Block.MinTsUS > b.Block.MinTsUS
			}
			if a.Segment.Manifest.SegmentID != b.Segment.Manifest.SegmentID {
				return a.Segment.Manifest.SegmentID < b.Segment.Manifest.SegmentID
			}
			return a.Block.Index < b.Block.Index
		})
		return tasks
	}
	sort.SliceStable(tasks, func(i, j int) bool {
		a, b := tasks[i], tasks[j]
		if a.Block.MinTsUS != b.Block.MinTsUS {
			return a.Block.MinTsUS < b.Block.MinTsUS
		}
		if a.Block.MaxTsUS != b.Block.MaxTsUS {
			return a.Block.MaxTsUS < b.Block.MaxTsUS
		}
		if a.Segment.Manifest.SegmentID != b.Segment.Manifest.SegmentID {
			return a.Segment.Manifest.SegmentID < b.Segment.Manifest.SegmentID
		}
		return a.Block.Index < b.Block.Index
	})
	return tasks
}
