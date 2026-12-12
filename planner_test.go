package rangecoalesce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

const (
	KiB = 1024
	MiB = 1024 * 1024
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

// buildControlWorkload builds the 2 MiB synthetic control workload from Table 1 & Table 2:
// 6 frames of 4 KiB with gaps 4, 32, 96, 384, and 768 KiB (last frame ends at 1308 KiB).
func buildControlWorkload() ([]Fragment, []byte) {
	obj := make([]byte, 2*MiB)
	for i := 0; i < len(obj); i += 32 {
		h := sha256.Sum256([]byte(fmt.Sprintf("block-%d", i)))
		copy(obj[i:], h[:])
	}
	gaps := []int64{4 * KiB, 32 * KiB, 96 * KiB, 384 * KiB, 768 * KiB}
	frags := make([]Fragment, 0, 6)
	var off int64
	for i := 0; i < 6; i++ {
		frags = append(frags, Fragment{
			ArchiveKey: "archive_01.zip",
			Offset:     off,
			Length:     4 * KiB,
		})
		off += 4 * KiB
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
			wantTotal:  24 * KiB,
			wantExcess: 0,
		},
		{
			name:       "Control (128 KiB / 2 MiB / 2)",
			opts:       PlanOptions{GapSize: 128 * KiB, RangeSize: 2 * MiB, ItemsInRange: 2},
			wantReqs:   4,
			wantTotal:  124 * KiB,
			wantExcess: 100 * KiB,
		},
		{
			name:       "RangeSize cap (128 KiB / 64 KiB / 2)",
			opts:       PlanOptions{GapSize: 128 * KiB, RangeSize: 64 * KiB, ItemsInRange: 2},
			wantReqs:   5,
			wantTotal:  28 * KiB,
			wantExcess: 4 * KiB,
		},
		{
			name:       "Hadoop S3A profile",
			opts:       PlanOptions{GapSize: 128*KiB - 1, RangeSize: 2 * MiB, ItemsInRange: 0},
			wantReqs:   3,
			wantTotal:  156 * KiB,
			wantExcess: 132 * KiB,
		},
		{
			name:       "Thanos profile",
			opts:       PlanOptions{GapSize: 512 * KiB, RangeSize: 0, ItemsInRange: 0},
			wantReqs:   2,
			wantTotal:  540 * KiB,
			wantExcess: 516 * KiB,
		},
		{
			name:       "object_store profile",
			opts:       PlanOptions{GapSize: 1 * MiB, RangeSize: 0, ItemsInRange: 0},
			wantReqs:   1,
			wantTotal:  1308 * KiB,
			wantExcess: 1284 * KiB,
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

	baseline, err := Fetch(context.Background(), reader, shuffled, PlanOptions{ItemsInRange: 1}, 4)
	if err != nil {
		t.Fatalf("baseline Fetch failed: %v", err)
	}

	configs := []PlanOptions{
		{GapSize: 128 * KiB, RangeSize: 2 * MiB, ItemsInRange: 2},
		{GapSize: 128 * KiB, RangeSize: 64 * KiB, ItemsInRange: 2},
		{GapSize: 128*KiB - 1, RangeSize: 2 * MiB, ItemsInRange: 0},
		{GapSize: 512 * KiB, RangeSize: 0, ItemsInRange: 0},
		{GapSize: 1 * MiB, RangeSize: 0, ItemsInRange: 0},
	}

	for idx, opts := range configs {
		got, err := Fetch(context.Background(), reader, shuffled, opts, 4)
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
		plan, err := Plan(nil, PlanOptions{GapSize: 128 * KiB})
		if err != nil || plan != nil {
			t.Fatalf("got (%v, %v), want (nil, nil)", plan, err)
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
	})

	t.Run("single fragment larger than RangeSize is preserved", func(t *testing.T) {
		frags := []Fragment{
			{ArchiveKey: "big.zip", Offset: 0, Length: 128 * KiB},
			{ArchiveKey: "big.zip", Offset: 128 * KiB, Length: 4 * KiB},
		}
		plan, err := Plan(frags, PlanOptions{GapSize: 64 * KiB, RangeSize: 64 * KiB})
		if err != nil {
			t.Fatalf("Plan failed: %v", err)
		}
		if len(plan) != 2 || plan[0].Length != 128*KiB || plan[1].Length != 4*KiB {
			t.Fatalf("unexpected plan: %+v", plan)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		valid := []Fragment{{ArchiveKey: "a.zip", Offset: 0, Length: 10}}
		if _, err := Plan(valid, PlanOptions{GapSize: -1}); !errors.Is(err, ErrInvalidOption) {
			t.Errorf("expected ErrInvalidOption, got %v", err)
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
	})
}

func TestExecuteConcurrencyAndCancellation(t *testing.T) {
	objs := make(map[string][]byte)
	var frags []Fragment
	for a := 0; a < 8; a++ {
		key := fmt.Sprintf("arc_%02d.zip", a)
		objs[key] = bytes.Repeat([]byte{byte(a + 1)}, 64*KiB)
		frags = append(frags, Fragment{ArchiveKey: key, Offset: 0, Length: 4 * KiB})
	}

	reader := &memRangeReader{objects: objs, delay: 5 * time.Millisecond}
	out, err := Fetch(context.Background(), reader, frags, PlanOptions{ItemsInRange: 1}, 3)
	if err != nil {
		t.Fatalf("Fetch failed: %v", err)
	}
	if len(out) != len(frags) {
		t.Fatalf("len(out) = %d, want %d", len(out), len(frags))
	}
	if max := reader.maxActive.Load(); max > 3 {
		t.Errorf("max concurrent reads = %d, want <= 3", max)
	}

	// Error propagation and cancellation
	failReader := &memRangeReader{objects: objs, failKey: "arc_03.zip"}
	if _, err := Fetch(context.Background(), failReader, frags, PlanOptions{ItemsInRange: 1}, 4); err == nil {
		t.Fatalf("expected error from failing RangeReader")
	}
}

func benchmarkPlanN(b *testing.B, n, archives int) {
	frags := make([]Fragment, 0, n)
	perArch := n / archives
	rem := n % archives
	for a := 0; a < archives; a++ {
		cnt := perArch
		if a < rem {
			cnt++
		}
		key := fmt.Sprintf("logs_%03d.zip", a+1)
		for f := cnt - 1; f >= 0; f-- {
			frags = append(frags, Fragment{ArchiveKey: key, Offset: int64(f) * 72 * KiB, Length: 8 * KiB})
		}
	}
	opts := PlanOptions{GapSize: 256 * KiB, RangeSize: 2 * MiB, ItemsInRange: 16}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Plan(frags, opts); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlan256(b *testing.B)   { benchmarkPlanN(b, 256, 4) }
func BenchmarkPlan1000(b *testing.B)  { benchmarkPlanN(b, 1000, 16) }
func BenchmarkPlan10000(b *testing.B) { benchmarkPlanN(b, 10000, 64) }
