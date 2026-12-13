package rangecoalesce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

const (
	kiB = 1024
	miB = 1024 * 1024
)

type memRangeReader struct {
	objects   map[string][]byte
	delay     time.Duration
	failKey   string
	inFlight  atomic.Int32
	maxActive atomic.Int32
	calls     atomic.Int32
}

func (m *memRangeReader) ReadRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	cur := m.inFlight.Add(1)
	for {
		prev := m.maxActive.Load()
		if cur <= prev || m.maxActive.CompareAndSwap(prev, cur) {
			break
		}
	}
	defer m.inFlight.Add(-1)
	m.calls.Add(1)

	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if m.failKey != "" && key == m.failKey {
		return nil, errors.New("injected storage error")
	}
	obj, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("object %q not found", key)
	}
	if offset+length > int64(len(obj)) {
		return nil, fmt.Errorf("range [%d, +%d) out of bounds (%d)", offset, length, len(obj))
	}
	res := make([]byte, length)
	copy(res, obj[offset:offset+length])
	return res, nil
}

type funcRangeReader func(ctx context.Context, key string, offset, length int64) ([]byte, error)

func (f funcRangeReader) ReadRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	return f(ctx, key, offset, length)
}

// buildControlWorkload builds the 2 MiB synthetic control workload from Table 1 & Table 2:
// 6 frames of 4 KiB with gaps 4, 32, 96, 384, and 768 KiB (last frame ends at 1308 KiB).
func buildControlWorkload() ([]Fragment, []byte) {
	obj := make([]byte, 2*miB)
	for i := 0; i < len(obj); i += 32 {
		h := sha256.Sum256(fmt.Appendf(nil, "block-%d", i))
		copy(obj[i:], h[:])
	}
	gaps := []int64{4 * kiB, 32 * kiB, 96 * kiB, 384 * kiB, 768 * kiB}
	frags := make([]Fragment, 0, 6)
	var off int64
	for i := range 6 {
		frags = append(frags, Fragment{
			ArchiveKey: "archive_01.zip",
			Offset:     off,
			Length:     4 * kiB,
		})
		off += 4 * kiB
		if i < len(gaps) {
			off += gaps[i]
		}
	}
	return frags, obj
}

func TestPlanControlWorkloadTable2(t *testing.T) {
	frags, _ := buildControlWorkload()

	cases := []struct {
		name       string
		opts       PlanOptions
		wantReqs   int
		wantTotal  int64
		wantExcess int64
	}{
		{
			name:       "Baseline",
			opts:       PlanOptions{GapSize: 0, RangeSize: 0, ItemsInRange: 1},
			wantReqs:   6,
			wantTotal:  24 * kiB,
			wantExcess: 0,
		},
		{
			name:       "Control (128 KiB / 2 MiB / 2)",
			opts:       PlanOptions{GapSize: 128 * kiB, RangeSize: 2 * miB, ItemsInRange: 2},
			wantReqs:   4,
			wantTotal:  124 * kiB,
			wantExcess: 100 * kiB,
		},
		{
			name:       "RangeSize cap (128 KiB / 64 KiB / 2)",
			opts:       PlanOptions{GapSize: 128 * kiB, RangeSize: 64 * kiB, ItemsInRange: 2},
			wantReqs:   5,
			wantTotal:  28 * kiB,
			wantExcess: 4 * kiB,
		},
		{
			name:       "Hadoop S3A profile",
			opts:       PlanOptions{GapSize: 128*kiB - 1, RangeSize: 2 * miB, ItemsInRange: 0},
			wantReqs:   3,
			wantTotal:  156 * kiB,
			wantExcess: 132 * kiB,
		},
		{
			name:       "Thanos profile",
			opts:       PlanOptions{GapSize: 512 * kiB, RangeSize: 0, ItemsInRange: 0},
			wantReqs:   2,
			wantTotal:  540 * kiB,
			wantExcess: 516 * kiB,
		},
		{
			name:       "object_store profile",
			opts:       PlanOptions{GapSize: 1 * miB, RangeSize: 0, ItemsInRange: 0},
			wantReqs:   1,
			wantTotal:  1308 * kiB,
			wantExcess: 1284 * kiB,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := Plan(frags, tc.opts)
			if err != nil {
				t.Fatalf("Plan failed: %v", err)
			}
			stats := ComputeStats(frags, plan)
			if stats.Requests != tc.wantReqs {
				t.Errorf("Requests = %d, want %d", stats.Requests, tc.wantReqs)
			}
			if stats.TotalBytes != tc.wantTotal {
				t.Errorf("TotalBytes = %d, want %d", stats.TotalBytes, tc.wantTotal)
			}
			if stats.ExcessBytes != tc.wantExcess {
				t.Errorf("ExcessBytes = %d, want %d", stats.ExcessBytes, tc.wantExcess)
			}
		})
	}
}

func TestFetchByteEquivalenceAndOrder(t *testing.T) {
	ctrl, obj := buildControlWorkload()
	// Shuffle input order to verify InputIndex restoration.
	shuffled := []Fragment{ctrl[4], ctrl[1], ctrl[5], ctrl[0], ctrl[3], ctrl[2]}
	reader := &memRangeReader{objects: map[string][]byte{"archive_01.zip": obj}}

	baseline, err := Fetch(t.Context(), reader, shuffled, PlanOptions{ItemsInRange: 1}, 4)
	if err != nil {
		t.Fatalf("baseline Fetch failed: %v", err)
	}

	configs := []PlanOptions{
		{GapSize: 128 * kiB, RangeSize: 2 * miB, ItemsInRange: 2},
		{GapSize: 128 * kiB, RangeSize: 64 * kiB, ItemsInRange: 2},
		{GapSize: 128*kiB - 1, RangeSize: 2 * miB, ItemsInRange: 0},
		{GapSize: 512 * kiB, RangeSize: 0, ItemsInRange: 0},
		{GapSize: 1 * miB, RangeSize: 0, ItemsInRange: 0},
	}

	for idx, opts := range configs {
		got, err := Fetch(t.Context(), reader, shuffled, opts, 4)
		if err != nil {
			t.Fatalf("config %d Fetch failed: %v", idx, err)
		}
		if len(got) != len(baseline) {
			t.Fatalf("config %d len = %d, want %d", idx, len(got), len(baseline))
		}
		for i := range baseline {
			if !bytes.Equal(baseline[i], got[i]) {
				t.Errorf("config %d item %d bytes mismatch", idx, i)
			}
		}
	}
}

func TestPlanEdgeCases(t *testing.T) {
	t.Run("empty input", func(t *testing.T) {
		plan, err := Plan(nil, PlanOptions{GapSize: 128 * kiB})
		if err != nil || plan != nil {
			t.Fatalf("got (%v, %v), want (nil, nil)", plan, err)
		}
		stats := ComputeStats(nil, plan)
		if stats != (PlanStats{}) {
			t.Fatalf("empty stats = %+v, want zero", stats)
		}
	})

	t.Run("multi-archive grouping and overlapping/duplicate fragments", func(t *testing.T) {
		frags := []Fragment{
			{ArchiveKey: "b.zip", Offset: 100, Length: 50},
			{ArchiveKey: "a.zip", Offset: 10, Length: 30},
			{ArchiveKey: "a.zip", Offset: 20, Length: 40}, // overlaps [10,40) -> [10,60)
			{ArchiveKey: "a.zip", Offset: 20, Length: 40}, // duplicate
			{ArchiveKey: "b.zip", Offset: 150, Length: 20}, // adjacent (gap = 0)
		}
		plan, err := Plan(frags, PlanOptions{GapSize: 0, RangeSize: 1024, ItemsInRange: 10})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if len(plan) != 2 {
			t.Fatalf("len(plan) = %d, want 2", len(plan))
		}
		if plan[0].ArchiveKey != "a.zip" || plan[0].Offset != 10 || plan[0].Length != 50 || len(plan[0].Items) != 3 {
			t.Errorf("unexpected a.zip range: %+v", plan[0])
		}
		if plan[1].ArchiveKey != "b.zip" || plan[1].Offset != 100 || plan[1].Length != 70 || len(plan[1].Items) != 2 {
			t.Errorf("unexpected b.zip range: %+v", plan[1])
		}

		coalescedStats := ComputeStats(frags, plan)
		if coalescedStats.UsefulBytes != 120 || coalescedStats.TotalBytes != 120 || coalescedStats.ExcessBytes != 0 {
			t.Errorf("unexpected coalesced stats: %+v", coalescedStats)
		}

		separatePlan, err := Plan(frags, PlanOptions{ItemsInRange: 1})
		if err != nil {
			t.Fatalf("separate Plan failed: %v", err)
		}
		separateStats := ComputeStats(frags, separatePlan)
		if separateStats.UsefulBytes != 120 || separateStats.TotalBytes != 180 || separateStats.ExcessBytes != 60 {
			t.Errorf("unexpected separate stats: %+v", separateStats)
		}
	})

	t.Run("contained overlapping fragment preserves outer end and bytes", func(t *testing.T) {
		obj := make([]byte, 128)
		for i := range obj {
			obj[i] = byte(i)
		}
		frags := []Fragment{
			{ArchiveKey: "c.zip", Offset: 10, Length: 90}, // [10, 100)
			{ArchiveKey: "c.zip", Offset: 20, Length: 20}, // [20, 40) fully contained
		}
		plan, err := Plan(frags, PlanOptions{GapSize: 0, RangeSize: 1024, ItemsInRange: 10})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if len(plan) != 1 || plan[0].Offset != 10 || plan[0].Length != 90 {
			t.Fatalf("unexpected plan: %+v", plan)
		}
		stats := ComputeStats(frags, plan)
		if stats.UsefulBytes != 90 || stats.TotalBytes != 90 || stats.ExcessBytes != 0 {
			t.Errorf("unexpected stats: %+v", stats)
		}

		reader := &memRangeReader{objects: map[string][]byte{"c.zip": obj}}
		out, err := Fetch(t.Context(), reader, frags, PlanOptions{GapSize: 0}, 2)
		if err != nil {
			t.Fatalf("Fetch failed: %v", err)
		}
		if !bytes.Equal(out[0], obj[10:100]) || !bytes.Equal(out[1], obj[20:40]) {
			t.Errorf("fetched bytes mismatch for contained fragment")
		}
	})

	t.Run("deterministic tie-breaker order by length then input index", func(t *testing.T) {
		frags := []Fragment{
			{ArchiveKey: "t.zip", Offset: 10, Length: 30}, // idx 0
			{ArchiveKey: "t.zip", Offset: 10, Length: 15}, // idx 1 (same offset, shorter)
			{ArchiveKey: "t.zip", Offset: 10, Length: 15}, // idx 2 (duplicate of idx 1, higher InputIndex)
		}
		plan, err := Plan(frags, PlanOptions{GapSize: 0, ItemsInRange: 10})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if len(plan) != 1 {
			t.Fatalf("len(plan) = %d, want 1", len(plan))
		}
		want := []ItemPlacement{
			{InputIndex: 1, LocalOffset: 0, Length: 15},
			{InputIndex: 2, LocalOffset: 0, Length: 15},
			{InputIndex: 0, LocalOffset: 0, Length: 30},
		}
		if !slices.Equal(plan[0].Items, want) {
			t.Errorf("Items = %+v, want %+v", plan[0].Items, want)
		}
	})

	t.Run("single fragment larger than RangeSize is preserved", func(t *testing.T) {
		frags := []Fragment{
			{ArchiveKey: "big.zip", Offset: 0, Length: 128 * kiB},
			{ArchiveKey: "big.zip", Offset: 128 * kiB, Length: 4 * kiB},
		}
		plan, err := Plan(frags, PlanOptions{GapSize: 64 * kiB, RangeSize: 64 * kiB})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if len(plan) != 2 || plan[0].Length != 128*kiB || plan[1].Length != 4*kiB {
			t.Fatalf("unexpected plan: %+v", plan)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		valid := []Fragment{{ArchiveKey: "a.zip", Offset: 0, Length: 10}}
		if _, err := Plan(valid, PlanOptions{GapSize: -1}); !errors.Is(err, ErrInvalidOption) {
			t.Errorf("expected ErrInvalidOption for GapSize, got %v", err)
		}
		if _, err := Plan(valid, PlanOptions{RangeSize: -1}); !errors.Is(err, ErrInvalidOption) {
			t.Errorf("expected ErrInvalidOption for RangeSize, got %v", err)
		}
		if _, err := Plan(valid, PlanOptions{ItemsInRange: -1}); !errors.Is(err, ErrInvalidOption) {
			t.Errorf("expected ErrInvalidOption for ItemsInRange, got %v", err)
		}
		if _, err := Plan([]Fragment{{ArchiveKey: "", Offset: 0, Length: 10}}, PlanOptions{}); !errors.Is(err, ErrInvalidFragment) {
			t.Errorf("expected ErrInvalidFragment for empty key, got %v", err)
		}
		if _, err := Plan([]Fragment{{ArchiveKey: "a.zip", Offset: -1, Length: 10}}, PlanOptions{}); !errors.Is(err, ErrInvalidFragment) {
			t.Errorf("expected ErrInvalidFragment for negative offset, got %v", err)
		}
		if _, err := Plan([]Fragment{{ArchiveKey: "a.zip", Offset: 0, Length: 0}}, PlanOptions{}); !errors.Is(err, ErrInvalidFragment) {
			t.Errorf("expected ErrInvalidFragment for zero length, got %v", err)
		}
		if _, err := Plan([]Fragment{{ArchiveKey: "a.zip", Offset: 0, Length: -5}}, PlanOptions{}); !errors.Is(err, ErrInvalidFragment) {
			t.Errorf("expected ErrInvalidFragment for negative length, got %v", err)
		}
		if _, err := Plan([]Fragment{{ArchiveKey: "a.zip", Offset: math.MaxInt64 - 5, Length: 10}}, PlanOptions{}); !errors.Is(err, ErrInvalidFragment) {
			t.Errorf("expected ErrInvalidFragment for int64 overflow, got %v", err)
		}
	})
}

func TestFetchAndExecuteValidation(t *testing.T) {
	reader := &memRangeReader{objects: map[string][]byte{"a.zip": make([]byte, 64)}}
	validFrags := []Fragment{{ArchiveKey: "a.zip", Offset: 0, Length: 10}}
	validPlan := []PlannedRange{{
		ArchiveKey: "a.zip",
		Offset:     0,
		Length:     10,
		Items:      []ItemPlacement{{InputIndex: 0, LocalOffset: 0, Length: 10}},
	}}

	t.Run("nil reader and concurrency validation", func(t *testing.T) {
		if _, err := Fetch(t.Context(), nil, validFrags, PlanOptions{}, 1); !errors.Is(err, ErrNilReader) {
			t.Errorf("Fetch nil reader got %v, want ErrNilReader", err)
		}
		if _, err := Execute(t.Context(), nil, 1, validPlan, 1); !errors.Is(err, ErrNilReader) {
			t.Errorf("Execute nil reader got %v, want ErrNilReader", err)
		}
		if _, err := Fetch(t.Context(), reader, validFrags, PlanOptions{}, 0); !errors.Is(err, ErrInvalidConcurrency) {
			t.Errorf("Fetch concurrency=0 got %v, want ErrInvalidConcurrency", err)
		}
		if _, err := Execute(t.Context(), reader, 1, validPlan, -1); !errors.Is(err, ErrInvalidConcurrency) {
			t.Errorf("Execute concurrency=-1 got %v, want ErrInvalidConcurrency", err)
		}
	})

	t.Run("empty input returns nil, nil", func(t *testing.T) {
		out, err := Fetch(t.Context(), reader, nil, PlanOptions{}, 2)
		if err != nil || out != nil {
			t.Fatalf("Fetch(nil) = (%v, %v), want (nil, nil)", out, err)
		}
		out, err = Execute(t.Context(), reader, 0, nil, 2)
		if err != nil || out != nil {
			t.Fatalf("Execute(0, nil) = (%v, %v), want (nil, nil)", out, err)
		}
	})

	t.Run("invalid plan checks", func(t *testing.T) {
		badPlans := []struct {
			name         string
			numFragments int
			plan         []PlannedRange
		}{
			{
				name:         "negative numFragments",
				numFragments: -1,
				plan:         validPlan,
			},
			{
				name:         "non-zero numFragments with empty plan",
				numFragments: 1,
				plan:         nil,
			},
			{
				name:         "zero numFragments with non-empty plan",
				numFragments: 0,
				plan:         validPlan,
			},
			{
				name:         "empty ArchiveKey",
				numFragments: 1,
				plan: []PlannedRange{{
					ArchiveKey: "",
					Offset:     0,
					Length:     10,
					Items:      []ItemPlacement{{InputIndex: 0, LocalOffset: 0, Length: 10}},
				}},
			},
			{
				name:         "range bounds overflow",
				numFragments: 1,
				plan: []PlannedRange{{
					ArchiveKey: "a.zip",
					Offset:     math.MaxInt64 - 2,
					Length:     5,
					Items:      []ItemPlacement{{InputIndex: 0, LocalOffset: 0, Length: 1}},
				}},
			},
			{
				name:         "out-of-range InputIndex",
				numFragments: 1,
				plan: []PlannedRange{{
					ArchiveKey: "a.zip",
					Offset:     0,
					Length:     10,
					Items:      []ItemPlacement{{InputIndex: 1, LocalOffset: 0, Length: 10}},
				}},
			},
			{
				name:         "duplicate InputIndex",
				numFragments: 2,
				plan: []PlannedRange{{
					ArchiveKey: "a.zip",
					Offset:     0,
					Length:     10,
					Items: []ItemPlacement{
						{InputIndex: 0, LocalOffset: 0, Length: 5},
						{InputIndex: 0, LocalOffset: 5, Length: 5},
					},
				}},
			},
			{
				name:         "item slice exceeds range length",
				numFragments: 1,
				plan: []PlannedRange{{
					ArchiveKey: "a.zip",
					Offset:     0,
					Length:     10,
					Items:      []ItemPlacement{{InputIndex: 0, LocalOffset: 6, Length: 5}},
				}},
			},
		}

		for _, tc := range badPlans {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := Execute(t.Context(), reader, tc.numFragments, tc.plan, 2); !errors.Is(err, ErrInvalidPlan) {
					t.Errorf("got %v, want ErrInvalidPlan", err)
				}
			})
		}
	})

	t.Run("short read returns ErrShortRead", func(t *testing.T) {
		shortReader := funcRangeReader(func(_ context.Context, _ string, _, length int64) ([]byte, error) {
			return make([]byte, length-1), nil
		})
		if _, err := Fetch(t.Context(), shortReader, validFrags, PlanOptions{}, 1); !errors.Is(err, ErrShortRead) {
			t.Errorf("got %v, want ErrShortRead", err)
		}
	})
}

func TestExecuteConcurrencyAndCancellation(t *testing.T) {
	t.Run("enforces exact concurrency limit and preserves contents", func(t *testing.T) {
		objs := make(map[string][]byte)
		var frags []Fragment
		for a := range 8 {
			key := fmt.Sprintf("arc_%02d.zip", a)
			objs[key] = bytes.Repeat([]byte{byte(a + 1)}, 64*kiB)
			frags = append(frags, Fragment{ArchiveKey: key, Offset: 0, Length: 4 * kiB})
		}

		const concurrency = 3
		entered := make(chan struct{}, 8)
		release := make(chan struct{})
		var active, maxActive atomic.Int32

		barrierReader := funcRangeReader(func(ctx context.Context, key string, offset, length int64) ([]byte, error) {
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer active.Add(-1)

			entered <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return slices.Clone(objs[key][offset : offset+length]), nil
		})

		type fetchRes struct {
			out [][]byte
			err error
		}
		done := make(chan fetchRes, 1)
		go func() {
			out, err := Fetch(t.Context(), barrierReader, frags, PlanOptions{ItemsInRange: 1}, concurrency)
			done <- fetchRes{out: out, err: err}
		}()

		for range concurrency {
			select {
			case <-entered:
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for %d concurrent workers", concurrency)
			}
		}
		if got := maxActive.Load(); got != concurrency {
			t.Errorf("max active reads = %d, want %d", got, concurrency)
		}
		close(release)

		res := <-done
		if res.err != nil {
			t.Fatalf("Fetch failed: %v", res.err)
		}
		if len(res.out) != len(frags) {
			t.Fatalf("len(out) = %d, want %d", len(res.out), len(frags))
		}
		for a := range 8 {
			want := bytes.Repeat([]byte{byte(a + 1)}, 4*kiB)
			if !bytes.Equal(res.out[a], want) {
				t.Errorf("out[%d] bytes mismatch", a)
			}
		}
	})

	t.Run("error cancels sibling in-flight worker", func(t *testing.T) {
		frags := []Fragment{
			{ArchiveKey: "slow.zip", Offset: 0, Length: 4 * kiB},
			{ArchiveKey: "fail.zip", Offset: 0, Length: 4 * kiB},
		}
		slowStarted := make(chan struct{})
		var siblingCancelled atomic.Bool
		sentinelErr := errors.New("injected storage failure")

		reader := funcRangeReader(func(ctx context.Context, key string, _, length int64) ([]byte, error) {
			if key == "slow.zip" {
				close(slowStarted)
				select {
				case <-ctx.Done():
					siblingCancelled.Store(true)
					return nil, ctx.Err()
				case <-time.After(2 * time.Second):
					return make([]byte, length), nil
				}
			}
			select {
			case <-slowStarted:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return nil, sentinelErr
		})

		_, err := Fetch(t.Context(), reader, frags, PlanOptions{ItemsInRange: 1}, 2)
		if !errors.Is(err, sentinelErr) {
			t.Fatalf("got err = %v, want %v", err, sentinelErr)
		}
		if !siblingCancelled.Load() {
			t.Errorf("expected sibling in-flight read to be cancelled on error")
		}
	})

	t.Run("caller context cancellation pre-cancelled and mid-flight", func(t *testing.T) {
		frags := []Fragment{
			{ArchiveKey: "a.zip", Offset: 0, Length: 4 * kiB},
			{ArchiveKey: "b.zip", Offset: 0, Length: 4 * kiB},
		}

		preCtx, preCancel := context.WithCancel(t.Context())
		preCancel()
		noopReader := funcRangeReader(func(_ context.Context, _ string, _, length int64) ([]byte, error) {
			return make([]byte, length), nil
		})
		if _, err := Fetch(preCtx, noopReader, frags, PlanOptions{ItemsInRange: 1}, 2); !errors.Is(err, context.Canceled) {
			t.Errorf("pre-cancelled Fetch got %v, want context.Canceled", err)
		}

		midCtx, midCancel := context.WithCancel(t.Context())
		started := make(chan struct{}, 2)
		blockingReader := funcRangeReader(func(ctx context.Context, _ string, _, _ int64) ([]byte, error) {
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		})
		errCh := make(chan error, 1)
		go func() {
			_, err := Fetch(midCtx, blockingReader, frags, PlanOptions{ItemsInRange: 1}, 2)
			errCh <- err
		}()

		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for worker start")
		}
		midCancel()

		if err := <-errCh; !errors.Is(err, context.Canceled) {
			t.Errorf("mid-flight cancelled Fetch got %v, want context.Canceled", err)
		}
	})
}

func benchmarkPlanN(b *testing.B, n, archives int) {
	frags := make([]Fragment, 0, n)
	perArch := n / archives
	rem := n % archives
	for a := range archives {
		cnt := perArch
		if a < rem {
			cnt++
		}
		key := fmt.Sprintf("logs_%03d.zip", a+1)
		for f := cnt - 1; f >= 0; f-- {
			frags = append(frags, Fragment{ArchiveKey: key, Offset: int64(f) * 72 * kiB, Length: 8 * kiB})
		}
	}
	opts := PlanOptions{GapSize: 256 * kiB, RangeSize: 2 * miB, ItemsInRange: 16}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := Plan(frags, opts); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlan256(b *testing.B)   { benchmarkPlanN(b, 256, 4) }
func BenchmarkPlan1000(b *testing.B)  { benchmarkPlanN(b, 1000, 16) }
func BenchmarkPlan10000(b *testing.B) { benchmarkPlanN(b, 10000, 64) }
