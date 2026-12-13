package runner

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/izhboldin/paper_golib"
	"github.com/izhboldin/paper_golib/bench/internal/archive"
	"github.com/izhboldin/paper_golib/bench/internal/store"
	"github.com/klauspost/compress/zstd"
)

type SeedConfig struct {
	Clean               bool
	IncludeControl      bool
	IncludeRealistic    bool
	GapsKiB             []int
	ArchivesPerScenario int
	FramesPerArchive    int
	FrameSizeKiB        int
	SeedBase            int64
}

type RunConfig struct {
	Scenario      string
	Pairs         int
	Concurrency   int
	Opts          rangecoalesce.PlanOptions
	UseToxiproxy  bool
	LatencyMs     int
	JitterMs      int
	BandwidthKBps int
}

type ScenarioResult struct {
	Scenario   string
	Frames     int
	UsefulKiB  int64
	BaseReqs   int64
	CoalReqs   int64
	ExcessKiB  float64
	BaseMedian time.Duration
	CoalMedian time.Duration
	BaseMBps   float64
	CoalMBps   float64
	DeltaPct   float64
}

type ControlCheckResult struct {
	Name        string
	Requests    int64
	TotalBytes  int64
	ExcessBytes int64
}

func Seed(ctx context.Context, s3 *store.S3Client, pg *store.PGStore, ch *store.CHStore, cfg SeedConfig) error {
	if cfg.Clean {
		if err := pg.TruncateArchives(ctx); err != nil {
			return fmt.Errorf("truncate postgres: %w", err)
		}
		if err := ch.TruncateEntries(ctx); err != nil {
			return fmt.Errorf("truncate clickhouse: %w", err)
		}
	}

	seedCounter := cfg.SeedBase
	uploadAndIndex := func(scenario string, gapBytes uint64, arc archive.BuiltArchive) error {
		if err := s3.PutArchive(ctx, arc.ID.String(), arc.Data); err != nil {
			return fmt.Errorf("put archive %s to S3: %w", arc.ID, err)
		}
		if err := pg.InsertArchive(ctx, arc.ID, int64(len(arc.Data))); err != nil {
			return fmt.Errorf("insert archive %s to PostgreSQL: %w", arc.ID, err)
		}
		if err := ch.InsertEntries(ctx, scenario, gapBytes, arc.ID, arc.Entries); err != nil {
			return fmt.Errorf("insert entries for %s to ClickHouse: %w", arc.ID, err)
		}
		return nil
	}

	if cfg.IncludeControl {
		seedCounter++
		arc, err := archive.BuildControlArchive(seedCounter)
		if err != nil {
			return err
		}
		if err := uploadAndIndex("control", 0, arc); err != nil {
			return err
		}
		fmt.Printf("seeded scenario=control archive=%s size=%dB entries=%d\n", arc.ID, len(arc.Data), len(arc.Entries))
	}

	const kiB = 1024
	for _, gKiB := range cfg.GapsKiB {
		scenario := fmt.Sprintf("gap_%dkib", gKiB)
		gapBytes := gKiB * kiB
		for a := 0; a < cfg.ArchivesPerScenario; a++ {
			seedCounter++
			arc, err := archive.BuildArchive(seedCounter, cfg.FramesPerArchive, cfg.FrameSizeKiB*kiB, gapBytes)
			if err != nil {
				return fmt.Errorf("build %s #%d: %w", scenario, a, err)
			}
			if err := uploadAndIndex(scenario, uint64(gapBytes), arc); err != nil {
				return err
			}
		}
		fmt.Printf("seeded scenario=%s archives=%d frames=%d\n",
			scenario, cfg.ArchivesPerScenario, cfg.ArchivesPerScenario*cfg.FramesPerArchive)
	}

	if cfg.IncludeRealistic {
		if err := seedRealisticWorkloads(seedCounter, uploadAndIndex); err != nil {
			return err
		}
	}

	return nil
}

func seedRealisticWorkloads(seedCounter int64, uploadAndIndex func(string, uint64, archive.BuiltArchive) error) error {
	const kiB = 1024
	rng := rand.New(rand.NewSource(seedCounter + 777))

	genSizes := func(count, minKiB, maxKiB int) []int {
		sz := make([]int, count)
		for i := range sz {
			sz[i] = (minKiB + rng.Intn(maxKiB-minKiB+1)) * kiB
		}
		return sz
	}

	// 1. Clustered selection: 6 archives x 200 variable log frames (2-24 KiB), ~26% selected in time-window bursts.
	var clusteredSel int
	for a := 0; a < 6; a++ {
		seedCounter++
		sizes := genSizes(200, 2, 24)
		arc, err := archive.BuildRealisticArchive(seedCounter, sizes, func(idx int) bool {
			// Select short clusters inside each 32-frame window with occasional singletons skipped inside clusters.
			pos := idx % 32
			return pos < 10 && pos != 4 && pos != 8
		})
		if err != nil {
			return err
		}
		for _, e := range arc.Entries {
			if e.Selected {
				clusteredSel++
			}
		}
		if err := uploadAndIndex("real_clustered", 1000001, arc); err != nil {
			return err
		}
	}
	fmt.Printf("seeded scenario=real_clustered archives=6 selected=%d\n", clusteredSel)

	// 2. Sparse & skewed across 8 archives: 2 dense archives (~35 selected frames) + 6 sparse archives (2-4 scattered frames).
	var sparseSel int
	for a := 0; a < 8; a++ {
		seedCounter++
		sizes := genSizes(150, 2, 24)
		arc, err := archive.BuildRealisticArchive(seedCounter, sizes, func(idx int) bool {
			if a < 2 {
				return idx%4 == 0 && idx < 140
			}
			return idx == 10 || idx == 65 || idx == 125
		})
		if err != nil {
			return err
		}
		for _, e := range arc.Entries {
			if e.Selected {
				sparseSel++
			}
		}
		if err := uploadAndIndex("real_sparse_skewed", 1000002, arc); err != nil {
			return err
		}
	}
	fmt.Printf("seeded scenario=real_sparse_skewed archives=8 selected=%d\n", sparseSel)

	// 3. Mixed small frames (4-16 KiB) + large frames (128-384 KiB), including frames > RangeSize=64 KiB.
	var mixedSel int
	for a := 0; a < 4; a++ {
		seedCounter++
		sizes := make([]int, 90)
		for i := range sizes {
			if i == 20 || i == 60 {
				sizes[i] = (160 + rng.Intn(160)) * kiB
			} else {
				sizes[i] = (4 + rng.Intn(13)) * kiB
			}
		}
		arc, err := archive.BuildRealisticArchive(seedCounter, sizes, func(idx int) bool {
			return (idx >= 5 && idx < 18) || idx == 20 || (idx >= 35 && idx < 52 && idx%2 == 1) || idx == 60
		})
		if err != nil {
			return err
		}
		for _, e := range arc.Entries {
			if e.Selected {
				mixedSel++
			}
		}
		if err := uploadAndIndex("real_mixed_large", 1000003, arc); err != nil {
			return err
		}
	}
	fmt.Printf("seeded scenario=real_mixed_large archives=4 selected=%d\n", mixedSel)
	return nil
}

// VerifyControl validates all six Table 2 configurations against the live control archive in MinIO,
// shuffling input fragments to verify InputIndex restoration, bytes.Equal, and zstd decoding.
func VerifyControl(
	ctx context.Context,
	s3 *store.S3Client,
	pg *store.PGStore,
	ch *store.CHStore,
) ([]ControlCheckResult, error) {
	fragments, usefulBytes, err := loadScenarioFragments(ctx, pg, ch, "control")
	if err != nil {
		return nil, err
	}
	if len(fragments) != 6 {
		return nil, fmt.Errorf("control scenario has %d fragments, want 6", len(fragments))
	}

	shuffled := make([]rangecoalesce.Fragment, len(fragments))
	copy(shuffled, fragments)
	rng := rand.New(rand.NewSource(12345))
	rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })

	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer dec.Close()

	const kiB = 1024
	const miB = 1024 * 1024
	configs := []struct {
		name       string
		opts       rangecoalesce.PlanOptions
		wantReqs   int64
		wantTotal  int64
		wantExcess int64
	}{
		{"Baseline (0 / 0 / 1)", rangecoalesce.PlanOptions{ItemsInRange: 1}, 6, 24 * kiB, 0},
		{"Control (128 KiB / 2 MiB / 2)", rangecoalesce.PlanOptions{GapSize: 128 * kiB, RangeSize: 2 * miB, ItemsInRange: 2}, 4, 124 * kiB, 100 * kiB},
		{"RangeCap (128 KiB / 64 KiB / 2)", rangecoalesce.PlanOptions{GapSize: 128 * kiB, RangeSize: 64 * kiB, ItemsInRange: 2}, 5, 28 * kiB, 4 * kiB},
		{"Hadoop S3A (128 KiB-1 / 2 MiB / 0)", rangecoalesce.PlanOptions{GapSize: 128*kiB - 1, RangeSize: 2 * miB}, 3, 156 * kiB, 132 * kiB},
		{"Thanos (512 KiB / 0 / 0)", rangecoalesce.PlanOptions{GapSize: 512 * kiB}, 2, 540 * kiB, 516 * kiB},
		{"object_store (1 MiB / 0 / 0)", rangecoalesce.PlanOptions{GapSize: 1 * miB}, 1, 1308 * kiB, 1284 * kiB},
	}

	var baseOut [][]byte
	out := make([]ControlCheckResult, 0, len(configs))
	for idx, tc := range configs {
		s3.ResetStats()
		got, err := rangecoalesce.Fetch(ctx, s3, shuffled, tc.opts, 4)
		if err != nil {
			return nil, fmt.Errorf("%s fetch failed: %w", tc.name, err)
		}
		reqs, bytesRead := s3.Stats()
		excess := bytesRead - usefulBytes
		if reqs != tc.wantReqs || bytesRead != tc.wantTotal || excess != tc.wantExcess {
			return nil, fmt.Errorf("%s stats = (reqs=%d, total=%d, excess=%d), want (%d, %d, %d)",
				tc.name, reqs, bytesRead, excess, tc.wantReqs, tc.wantTotal, tc.wantExcess)
		}
		if idx == 0 {
			baseOut = got
		}
		if err := verifyFrames(dec, baseOut, got); err != nil {
			return nil, fmt.Errorf("%s verification failed: %w", tc.name, err)
		}
		out = append(out, ControlCheckResult{
			Name:        tc.name,
			Requests:    reqs,
			TotalBytes:  bytesRead,
			ExcessBytes: excess,
		})
	}
	return out, nil
}

func Run(
	ctx context.Context,
	s3 *store.S3Client,
	pg *store.PGStore,
	ch *store.CHStore,
	toxi *store.ToxiClient,
	cfg RunConfig,
) ([]ScenarioResult, error) {
	if cfg.UseToxiproxy && toxi != nil {
		if err := toxi.EnsureProxy(ctx, "minio", "0.0.0.0:9002", "minio:9000"); err != nil {
			return nil, fmt.Errorf("ensure toxiproxy: %w", err)
		}
		if err := toxi.Configure(ctx, "minio", cfg.LatencyMs, cfg.JitterMs, cfg.BandwidthKBps); err != nil {
			return nil, fmt.Errorf("configure toxiproxy: %w", err)
		}
	}

	summaries, err := ch.ListScenarios(ctx)
	if err != nil {
		return nil, fmt.Errorf("list scenarios: %w", err)
	}
	if len(summaries) == 0 {
		return nil, fmt.Errorf("no scenarios found in ClickHouse (run seed first)")
	}

	dec, err := zstd.NewReader(nil)
	if err != nil {
		return nil, err
	}
	defer dec.Close()

	baseOpts := rangecoalesce.PlanOptions{GapSize: 0, RangeSize: 0, ItemsInRange: 1}
	var results []ScenarioResult

	for _, sum := range summaries {
		if cfg.Scenario != "" && sum.Scenario != cfg.Scenario {
			continue
		}
		fragments, usefulBytes, err := loadScenarioFragments(ctx, pg, ch, sum.Scenario)
		if err != nil {
			return nil, err
		}
		if len(fragments) == 0 {
			continue
		}

		// Shuffle a copy so every run verifies InputIndex order restoration across S3 responses.
		rng := rand.New(rand.NewSource(42))
		rng.Shuffle(len(fragments), func(i, j int) { fragments[i], fragments[j] = fragments[j], fragments[i] })

		baseTimes := make([]time.Duration, 0, cfg.Pairs)
		coalTimes := make([]time.Duration, 0, cfg.Pairs)
		var baseReqs, coalReqs, coalBytesRead int64

		for p := 0; p < cfg.Pairs; p++ {
			runOne := func(opts rangecoalesce.PlanOptions) ([][]byte, time.Duration, int64, int64, error) {
				s3.ResetStats()
				t0 := time.Now()
				out, err := rangecoalesce.Fetch(ctx, s3, fragments, opts, cfg.Concurrency)
				dt := time.Since(t0)
				reqs, bRead := s3.Stats()
				return out, dt, reqs, bRead, err
			}

			var baseOut, coalOut [][]byte
			var tb, tc time.Duration
			var rb, rc, bc int64

			// Alternate mode order across pairs to average out transient host/network load.
			if p%2 == 0 {
				if baseOut, tb, rb, _, err = runOne(baseOpts); err != nil {
					return nil, err
				}
				if coalOut, tc, rc, bc, err = runOne(cfg.Opts); err != nil {
					return nil, err
				}
			} else {
				if coalOut, tc, rc, bc, err = runOne(cfg.Opts); err != nil {
					return nil, err
				}
				if baseOut, tb, rb, _, err = runOne(baseOpts); err != nil {
					return nil, err
				}
			}

			if p == 0 {
				if err := verifyFrames(dec, baseOut, coalOut); err != nil {
					return nil, fmt.Errorf("scenario %s verification failed: %w", sum.Scenario, err)
				}
				baseReqs = rb
				coalReqs = rc
				coalBytesRead = bc
			}

			baseTimes = append(baseTimes, tb)
			coalTimes = append(coalTimes, tc)
		}

		medBase := medianDuration(baseTimes)
		medCoal := medianDuration(coalTimes)
		vb := float64(usefulBytes) / (1e6 * medBase.Seconds())
		vc := float64(usefulBytes) / (1e6 * medCoal.Seconds())
		delta := (vc/vb - 1.0) * 100.0

		results = append(results, ScenarioResult{
			Scenario:   sum.Scenario,
			Frames:     len(fragments),
			UsefulKiB:  usefulBytes / 1024,
			BaseReqs:   baseReqs,
			CoalReqs:   coalReqs,
			ExcessKiB:  float64(coalBytesRead-usefulBytes) / 1024.0,
			BaseMedian: medBase,
			CoalMedian: medCoal,
			BaseMBps:   vb,
			CoalMBps:   vc,
			DeltaPct:   delta,
		})
	}

	return results, nil
}

func loadScenarioFragments(
	ctx context.Context,
	pg *store.PGStore,
	ch *store.CHStore,
	scenario string,
) ([]rangecoalesce.Fragment, int64, error) {
	rows, err := ch.SelectScenario(ctx, scenario)
	if err != nil {
		return nil, 0, fmt.Errorf("select scenario %s: %w", scenario, err)
	}
	if len(rows) == 0 {
		return nil, 0, nil
	}

	parentSet := make(map[uuid.UUID]struct{})
	for _, r := range rows {
		parentSet[r.ParentFileID] = struct{}{}
	}
	parentIDs := make([]uuid.UUID, 0, len(parentSet))
	for id := range parentSet {
		parentIDs = append(parentIDs, id)
	}
	archiveSizes, err := pg.GetArchiveSizes(ctx, parentIDs)
	if err != nil {
		return nil, 0, fmt.Errorf("verify PostgreSQL archives for %s: %w", scenario, err)
	}

	fragments := make([]rangecoalesce.Fragment, len(rows))
	var usefulBytes int64
	for i, r := range rows {
		archSize := archiveSizes[r.ParentFileID]
		if int64(r.ZipOffset+r.Size) > archSize {
			return nil, 0, fmt.Errorf("entry %s exceeds archive %s size (%d > %d)",
				r.ID, r.ParentFileID, r.ZipOffset+r.Size, archSize)
		}
		fragments[i] = rangecoalesce.Fragment{
			ArchiveKey: r.ParentFileID.String(),
			Offset:     int64(r.ZipOffset),
			Length:     int64(r.Size),
		}
		usefulBytes += int64(r.Size)
	}
	return fragments, usefulBytes, nil
}

func verifyFrames(dec *zstd.Decoder, baseOut, coalOut [][]byte) error {
	if len(baseOut) != len(coalOut) {
		return fmt.Errorf("frame count mismatch: base=%d coal=%d", len(baseOut), len(coalOut))
	}
	for i := range baseOut {
		if !bytes.Equal(baseOut[i], coalOut[i]) {
			return fmt.Errorf("frame %d byte mismatch", i)
		}
		if _, err := dec.DecodeAll(coalOut[i], nil); err != nil {
			return fmt.Errorf("frame %d zstd decode: %w", i, err)
		}
	}
	return nil
}

func medianDuration(durs []time.Duration) time.Duration {
	cp := make([]time.Duration, len(durs))
	copy(cp, durs)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	m := len(cp) / 2
	if len(cp)%2 == 1 {
		return cp[m]
	}
	return (cp[m-1] + cp[m]) / 2
}
