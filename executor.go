package rangecoalesce

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
)

var (
	// ErrNilReader indicates a nil RangeReader was supplied.
	ErrNilReader = errors.New("nil RangeReader")
	// ErrInvalidConcurrency indicates a non-positive concurrency limit.
	ErrInvalidConcurrency = errors.New("concurrency must be positive")
	// ErrInvalidPlan indicates an inconsistent or out-of-bounds execution plan.
	ErrInvalidPlan = errors.New("invalid plan")
	// ErrShortRead indicates that RangeReader returned fewer bytes than requested.
	ErrShortRead = errors.New("short range read")
)

// RangeReader abstracts fetching a single contiguous byte range from any S3-compatible client.
type RangeReader interface {
	ReadRange(ctx context.Context, key string, offset, length int64) ([]byte, error)
}

// Fetch plans and executes selective reads across all archives using a shared concurrency limit.
// Returned slices correspond 1-to-1 with the input fragments slice in its original order.
func Fetch(
	ctx context.Context,
	reader RangeReader,
	fragments []Fragment,
	opts PlanOptions,
	concurrency int,
) ([][]byte, error) {
	if reader == nil {
		return nil, ErrNilReader
	}
	if concurrency <= 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidConcurrency, concurrency)
	}
	plan, err := Plan(fragments, opts)
	if err != nil {
		return nil, err
	}
	return Execute(ctx, reader, len(fragments), plan, concurrency)
}

// Execute runs a precomputed plan with at most concurrency simultaneous RangeReader calls.
// Gap bytes are discarded immediately after copying out each fragment slice.
func Execute(
	ctx context.Context,
	reader RangeReader,
	numFragments int,
	plan []PlannedRange,
	concurrency int,
) ([][]byte, error) {
	if reader == nil {
		return nil, ErrNilReader
	}
	if concurrency <= 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidConcurrency, concurrency)
	}
	if err := validatePlan(numFragments, plan); err != nil {
		return nil, err
	}
	if numFragments == 0 {
		return nil, nil
	}

	out := make([][]byte, numFragments)
	workers := min(concurrency, len(plan))

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan PlannedRange)
	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for range workers {
		wg.Go(func() {
			for pr := range jobs {
				if runCtx.Err() != nil {
					return
				}
				buf, err := reader.ReadRange(runCtx, pr.ArchiveKey, pr.Offset, pr.Length)
				if err != nil {
					recordErr(fmt.Errorf("read %s [%d, +%d): %w", pr.ArchiveKey, pr.Offset, pr.Length, err))
					return
				}
				if int64(len(buf)) < pr.Length {
					recordErr(fmt.Errorf("read %s [%d, +%d): %w (got %d bytes)",
						pr.ArchiveKey, pr.Offset, pr.Length, ErrShortRead, len(buf)))
					return
				}
				for _, item := range pr.Items {
					// Copy into an independent slice so the larger coalesced buffer (with gap bytes) can be GC'd.
					fragBytes := make([]byte, item.Length)
					copy(fragBytes, buf[item.LocalOffset:item.LocalOffset+item.Length])
					out[item.InputIndex] = fragBytes
				}
			}
		})
	}

	for i := 0; i < len(plan) && runCtx.Err() == nil; i++ {
		select {
		case <-runCtx.Done():
		case jobs <- plan[i]:
		}
	}
	close(jobs)
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func validatePlan(numFragments int, plan []PlannedRange) error {
	if numFragments < 0 {
		return fmt.Errorf("%w: negative numFragments %d", ErrInvalidPlan, numFragments)
	}
	if numFragments == 0 && len(plan) == 0 {
		return nil
	}
	if numFragments == 0 || len(plan) == 0 {
		return fmt.Errorf("%w: numFragments=%d with %d planned ranges", ErrInvalidPlan, numFragments, len(plan))
	}

	seen := make([]bool, numFragments)
	for i, pr := range plan {
		if pr.ArchiveKey == "" {
			return fmt.Errorf("%w: range %d has empty ArchiveKey", ErrInvalidPlan, i)
		}
		if pr.Offset < 0 || pr.Length <= 0 || pr.Length > math.MaxInt64-pr.Offset {
			return fmt.Errorf("%w: range %d has invalid bounds [%d, +%d)", ErrInvalidPlan, i, pr.Offset, pr.Length)
		}
		for j, item := range pr.Items {
			if item.InputIndex < 0 || item.InputIndex >= numFragments {
				return fmt.Errorf("%w: range %d item %d has out-of-range InputIndex %d", ErrInvalidPlan, i, j, item.InputIndex)
			}
			if seen[item.InputIndex] {
				return fmt.Errorf("%w: duplicate InputIndex %d", ErrInvalidPlan, item.InputIndex)
			}
			seen[item.InputIndex] = true
			if item.LocalOffset < 0 || item.Length <= 0 || item.Length > pr.Length || item.LocalOffset > pr.Length-item.Length {
				return fmt.Errorf("%w: range %d item %d slice [%d, +%d) exceeds range length %d",
					ErrInvalidPlan, i, j, item.LocalOffset, item.Length, pr.Length)
			}
		}
	}
	return nil
}
