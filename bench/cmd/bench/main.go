package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/izhboldin/paper_golib"
	"github.com/izhboldin/paper_golib/bench/internal/runner"
	"github.com/izhboldin/paper_golib/bench/internal/store"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	switch os.Args[1] {
	case "seed":
		if err := runSeed(ctx, os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "seed error: %v\n", err)
			os.Exit(1)
		}
	case "run":
		if err := runBench(ctx, os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "run error: %v\n", err)
			os.Exit(1)
		}
	case "verify-control":
		if err := runVerifyControl(ctx, os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "verify-control error: %v\n", err)
			os.Exit(1)
		}
	default:
		usage()
		os.Exit(2)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "Usage: bench <seed|run|verify-control> [flags]")
}

type commonFlags struct {
	s3Endpoint string
	s3Access   string
	s3Secret   string
	s3Bucket   string
	pgDSN      string
	chURL      string
	chDB       string
	chUser     string
	chPass     string
}

func registerCommon(fs *flag.FlagSet) *commonFlags {
	c := &commonFlags{}
	fs.StringVar(&c.s3Endpoint, "s3-endpoint", "http://localhost:9000", "S3/MinIO or Toxiproxy endpoint")
	fs.StringVar(&c.s3Access, "s3-access", "minioadmin", "S3 access key")
	fs.StringVar(&c.s3Secret, "s3-secret", "minioadmin", "S3 secret key")
	fs.StringVar(&c.s3Bucket, "s3-bucket", "archives", "S3 bucket")
	fs.StringVar(&c.pgDSN, "pg-dsn", "postgres://bench:bench@localhost:5432/bench?sslmode=disable", "PostgreSQL DSN")
	fs.StringVar(&c.chURL, "ch-url", "http://localhost:8123", "ClickHouse HTTP URL")
	fs.StringVar(&c.chDB, "ch-db", "bench", "ClickHouse database")
	fs.StringVar(&c.chUser, "ch-user", "bench", "ClickHouse user")
	fs.StringVar(&c.chPass, "ch-pass", "bench", "ClickHouse password")
	return c
}

func connectAll(ctx context.Context, c *commonFlags, idleConns int) (*store.S3Client, *store.PGStore, *store.CHStore, error) {
	s3, err := store.NewS3Client(ctx, store.S3Config{
		Endpoint:       c.s3Endpoint,
		AccessKey:      c.s3Access,
		SecretKey:      c.s3Secret,
		Bucket:         c.s3Bucket,
		MaxIdleConns:   idleConns,
		RequestTimeout: 60 * time.Second,
	})
	if err != nil {
		return nil, nil, nil, err
	}
	pg, err := store.NewPGStore(ctx, c.pgDSN)
	if err != nil {
		s3.Close()
		return nil, nil, nil, err
	}
	ch := store.NewCHStore(c.chURL, c.chDB, c.chUser, c.chPass)
	return s3, pg, ch, nil
}

func runSeed(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	common := registerCommon(fs)
	var (
		clean            bool
		includeControl   bool
		includeRealistic bool
		gapsCSV          string
		archives         int
		frames           int
		frameKiB         int
		seedBase         int64
	)
	fs.BoolVar(&clean, "clean", true, "Truncate PostgreSQL and ClickHouse tables before seeding")
	fs.BoolVar(&includeControl, "control", true, "Include the 2 MiB control archive scenario")
	fs.BoolVar(&includeRealistic, "realistic", true, "Include clustered, sparse/skewed, and mixed-size realistic log scenarios")
	fs.StringVar(&gapsCSV, "gaps", "0,4,16,64,128,256,512,768,1024", "Comma-separated gap sizes in KiB")
	fs.IntVar(&archives, "archives", 4, "ZIP archives per gap scenario")
	fs.IntVar(&frames, "frames", 64, "zstd frames per archive")
	fs.IntVar(&frameKiB, "frame-kib", 8, "Target zstd frame size in KiB")
	fs.Int64Var(&seedBase, "seed", 1000, "Base deterministic RNG seed")
	if err := fs.Parse(args); err != nil {
		return err
	}

	gaps, err := parseIntCSV(gapsCSV)
	if err != nil {
		return err
	}

	s3, pg, ch, err := connectAll(ctx, common, 16)
	if err != nil {
		return err
	}
	defer s3.Close()
	defer pg.Close()

	return runner.Seed(ctx, s3, pg, ch, runner.SeedConfig{
		Clean:               clean,
		IncludeControl:      includeControl,
		IncludeRealistic:    includeRealistic,
		GapsKiB:             gaps,
		ArchivesPerScenario: archives,
		FramesPerArchive:    frames,
		FrameSizeKiB:        frameKiB,
		SeedBase:            seedBase,
	})
}

func runVerifyControl(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify-control", flag.ExitOnError)
	common := registerCommon(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	s3, pg, ch, err := connectAll(ctx, common, 8)
	if err != nil {
		return err
	}
	defer s3.Close()
	defer pg.Close()

	res, err := runner.VerifyControl(ctx, s3, pg, ch)
	if err != nil {
		return err
	}
	fmt.Printf("\n| Profile | GET Reqs | Total Bytes | Excess KiB | bytes.Equal + zstd |\n")
	fmt.Printf("|---|---:|---:|---:|---|\n")
	for _, r := range res {
		fmt.Printf("| %s | %d | %d | %d | PASS |\n", r.Name, r.Requests, r.TotalBytes, r.ExcessBytes/1024)
	}
	return nil
}

func runBench(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	common := registerCommon(fs)
	var (
		scenario      string
		pairs         int
		concurrency   int
		gapKiB        int64
		rangeKiB      int64
		items         int
		useToxi       bool
		toxiURL       string
		latencyMs     int
		jitterMs      int
		bandwidthKBps int
	)
	fs.StringVar(&scenario, "scenario", "", "Run only the specified scenario (default: all)")
	fs.IntVar(&pairs, "pairs", 10, "Alternating baseline/coalesced measurement pairs")
	fs.IntVar(&concurrency, "concurrency", 8, "Max concurrent S3 GET requests")
	fs.Int64Var(&gapKiB, "gap-kib", 256, "Planner GapSize in KiB")
	fs.Int64Var(&rangeKiB, "range-kib", 2048, "Planner RangeSize in KiB (0 disables)")
	fs.IntVar(&items, "items", 16, "Planner ItemsInRange limit (0 disables)")
	fs.BoolVar(&useToxi, "toxiproxy", false, "Configure Toxiproxy proxy before running")
	fs.StringVar(&toxiURL, "toxi-url", "http://localhost:8474", "Toxiproxy admin API URL")
	fs.IntVar(&latencyMs, "latency-ms", 0, "Downstream latency toxic in ms")
	fs.IntVar(&jitterMs, "jitter-ms", 0, "Downstream jitter toxic in ms")
	fs.IntVar(&bandwidthKBps, "bandwidth-kbps", 0, "Downstream bandwidth limit in KB/s (0 disables)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	const kiB = 1024
	s3, pg, ch, err := connectAll(ctx, common, concurrency*2)
	if err != nil {
		return err
	}
	defer s3.Close()
	defer pg.Close()

	var toxi *store.ToxiClient
	if useToxi {
		toxi = store.NewToxiClient(toxiURL)
	}

	results, err := runner.Run(ctx, s3, pg, ch, toxi, runner.RunConfig{
		Scenario:    scenario,
		Pairs:       pairs,
		Concurrency: concurrency,
		Opts: rangecoalesce.PlanOptions{
			GapSize:      gapKiB * kiB,
			RangeSize:    rangeKiB * kiB,
			ItemsInRange: items,
		},
		UseToxiproxy:  useToxi,
		LatencyMs:     latencyMs,
		JitterMs:      jitterMs,
		BandwidthKBps: bandwidthKBps,
	})
	if err != nil {
		return err
	}

	fmt.Printf("\n| Scenario | Frames | Useful KiB | Base Reqs | Coal Reqs | Excess KiB | T_base | T_coal | V_base MB/s | V_coal MB/s | Delta |\n")
	fmt.Printf("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range results {
		fmt.Printf("| %s | %d | %d | %d | %d | %.1f | %s | %s | %.2f | %.2f | %+.1f%% |\n",
			r.Scenario, r.Frames, r.UsefulKiB, r.BaseReqs, r.CoalReqs, r.ExcessKiB,
			r.BaseMedian.Round(100*time.Microsecond),
			r.CoalMedian.Round(100*time.Microsecond),
			r.BaseMBps, r.CoalMBps, r.DeltaPct)
	}
	return nil
}

func parseIntCSV(s string) ([]int, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		v, err := strconv.Atoi(strings.TrimSpace(p))
		if err != nil {
			return nil, fmt.Errorf("invalid integer %q: %w", p, err)
		}
		out = append(out, v)
	}
	return out, nil
}
