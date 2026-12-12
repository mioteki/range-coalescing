package rangecoalesce

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

var (
	// ErrInvalidConcurrency indicates a non-positive concurrency limit.
	ErrInvalidConcurrency = errors.New("concurrency must be positive")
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
		return nil, errors.New("nil RangeReader")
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
		return nil, errors.New("nil RangeReader")
	}
	if concurrency <= 0 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidConcurrency, concurrency)
	}
	if numFragments == 0 || len(plan) == 0 {
		return nil, nil
	}

	out := make([][]byte, numFragments)
	workers := concurrency
	if workers > len(plan) {
		workers = len(plan)
	}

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

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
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
		}()
	}

feed:
	for _, pr := range plan {
		select {
		case <-runCtx.Done():
			break feed
		case jobs <- pr:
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
