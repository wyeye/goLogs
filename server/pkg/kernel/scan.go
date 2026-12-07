package kernel

import "fmt"

// ScanBudget bounds how much stored (compressed) data and how many segments a
// single cold-path query may touch (docs/api.md §2, docs/architecture.md §9).
// A zero field means "no limit" for that dimension.
type ScanBudget struct {
	MaxBytes    int64 // compressed bytes of segment data to read
	MaxSegments int   // segments whose footer/blocks are read
}

// ScanStats reports what a cold-path query did. It is returned to API clients
// (`stats` in docs/api.md §3.1).
type ScanStats struct {
	CandidateSegments int   // after manifest filtering
	PrunedSegments    int   // excluded by footer/Bloom/time pruning
	ScannedSegments   int   // segments of which blocks were read
	ScannedBytes      int64 // compressed block bytes read
	SkippedSegments   int   // unreadable/corrupt segments that were skipped
	Truncated         bool  // scan stopped early (budget or timeout): result may be incomplete
}

// Add accumulates o into s.
func (s *ScanStats) Add(o ScanStats) {
	s.CandidateSegments += o.CandidateSegments
	s.PrunedSegments += o.PrunedSegments
	s.ScannedSegments += o.ScannedSegments
	s.ScannedBytes += o.ScannedBytes
	s.SkippedSegments += o.SkippedSegments
	s.Truncated = s.Truncated || o.Truncated
}

// BudgetExceededError is returned when the estimated scan exceeds the budget
// BEFORE any block is read (API error SCAN_BUDGET_EXCEEDED).
type BudgetExceededError struct {
	EstimatedBytes    int64
	EstimatedSegments int
	Budget            ScanBudget
}

func (e *BudgetExceededError) Error() string {
	return fmt.Sprintf("scan budget exceeded: estimated %d bytes / %d segments, budget %d bytes / %d segments",
		e.EstimatedBytes, e.EstimatedSegments, e.Budget.MaxBytes, e.Budget.MaxSegments)
}
