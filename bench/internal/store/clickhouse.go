package store

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/izhboldin/paper_golib/bench/internal/archive"
)

type EntryRow struct {
	ID           uuid.UUID
	ParentFileID uuid.UUID
	ZipOffset    uint64
	Size         uint64
	GapBytes     uint64
}

type ScenarioSummary struct {
	Scenario string
	GapBytes uint64
	Count    uint64
}

type CHStore struct {
	baseURL  string
	database string
	user     string
	password string
	client   *http.Client
}

func NewCHStore(baseURL, database, user, password string) *CHStore {
	return &CHStore{
		baseURL:  strings.TrimRight(baseURL, "/"),
		database: database,
		user:     user,
		password: password,
		client:   &http.Client{Timeout: 30 * time.Second},
	}
}

func (c *CHStore) TruncateEntries(ctx context.Context) error {
	if _, err := c.exec(ctx, `CREATE TABLE IF NOT EXISTS archive_entries (
		id UUID,
		parent_file_id UUID,
		zip_offset UInt64,
		size UInt64,
		scenario LowCardinality(String),
		gap_bytes UInt64,
		selected UInt8 DEFAULT 1
	) ENGINE = MergeTree() ORDER BY (scenario, parent_file_id, zip_offset)`, nil); err != nil {
		return err
	}
	if _, err := c.exec(ctx, "ALTER TABLE archive_entries ADD COLUMN IF NOT EXISTS selected UInt8 DEFAULT 1", nil); err != nil {
		return err
	}
	_, err := c.exec(ctx, "TRUNCATE TABLE IF EXISTS archive_entries", nil)
	return err
}

func (c *CHStore) InsertEntries(
	ctx context.Context,
	scenario string,
	gapBytes uint64,
	parentID uuid.UUID,
	entries []archive.EntryMeta,
) error {
	if len(entries) == 0 {
		return nil
	}
	var body bytes.Buffer
	parentStr := parentID.String()
	for _, e := range entries {
		sel := 0
		if e.Selected {
			sel = 1
		}
		fmt.Fprintf(&body, "%s\t%s\t%d\t%d\t%s\t%d\t%d\n",
			e.ID.String(), parentStr, e.ZipOffset, e.Size, escapeTSV(scenario), gapBytes, sel)
	}
	_, err := c.exec(ctx, "INSERT INTO archive_entries (id, parent_file_id, zip_offset, size, scenario, gap_bytes, selected) FORMAT TabSeparated", &body)
	return err
}

func (c *CHStore) ListScenarios(ctx context.Context) ([]ScenarioSummary, error) {
	q := "SELECT scenario, any(gap_bytes) AS g, countIf(selected = 1) AS cnt FROM archive_entries GROUP BY scenario HAVING cnt > 0 ORDER BY g, scenario FORMAT TabSeparated"
	out, err := c.exec(ctx, q, nil)
	if err != nil {
		return nil, err
	}
	var res []ScenarioSummary
	for _, line := range nonEmptyLines(out) {
		cols := strings.Split(line, "\t")
		if len(cols) != 3 {
			return nil, fmt.Errorf("unexpected ClickHouse row: %q", line)
		}
		gap, err := strconv.ParseUint(cols[1], 10, 64)
		if err != nil {
			return nil, err
		}
		cnt, err := strconv.ParseUint(cols[2], 10, 64)
		if err != nil {
			return nil, err
		}
		res = append(res, ScenarioSummary{Scenario: cols[0], GapBytes: gap, Count: cnt})
	}
	return res, nil
}

func (c *CHStore) SelectScenario(ctx context.Context, scenario string) ([]EntryRow, error) {
	q := fmt.Sprintf(
		"SELECT id, parent_file_id, zip_offset, size, gap_bytes FROM archive_entries WHERE scenario = '%s' AND selected = 1 ORDER BY parent_file_id, zip_offset FORMAT TabSeparated",
		escapeSQLString(scenario),
	)
	out, err := c.exec(ctx, q, nil)
	if err != nil {
		return nil, err
	}
	var rows []EntryRow
	for _, line := range nonEmptyLines(out) {
		cols := strings.Split(line, "\t")
		if len(cols) != 5 {
			return nil, fmt.Errorf("unexpected ClickHouse row: %q", line)
		}
		id, err := uuid.Parse(cols[0])
		if err != nil {
			return nil, err
		}
		parentID, err := uuid.Parse(cols[1])
		if err != nil {
			return nil, err
		}
		off, err := strconv.ParseUint(cols[2], 10, 64)
		if err != nil {
			return nil, err
		}
		sz, err := strconv.ParseUint(cols[3], 10, 64)
		if err != nil {
			return nil, err
		}
		gap, err := strconv.ParseUint(cols[4], 10, 64)
		if err != nil {
			return nil, err
		}
		rows = append(rows, EntryRow{
			ID:           id,
			ParentFileID: parentID,
			ZipOffset:    off,
			Size:         sz,
			GapBytes:     gap,
		})
	}
	return rows, nil
}

func (c *CHStore) exec(ctx context.Context, query string, body io.Reader) (string, error) {
	u, err := url.Parse(c.baseURL)
	if err != nil {
		return "", err
	}
	q := u.Query()
	q.Set("database", c.database)
	q.Set("query", query)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), body)
	if err != nil {
		return "", err
	}
	if c.user != "" {
		req.SetBasicAuth(c.user, c.password)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	respBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 300 {
		return "", fmt.Errorf("clickhouse HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}
	return string(respBytes), nil
}

func nonEmptyLines(s string) []string {
	raw := strings.Split(strings.TrimSpace(s), "\n")
	out := make([]string, 0, len(raw))
	for _, l := range raw {
		if l != "" {
			out = append(out, l)
		}
	}
	return out
}

func escapeSQLString(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	return strings.ReplaceAll(s, `'`, `\'`)
}

func escapeTSV(s string) string {
	r := strings.NewReplacer(`\`, `\\`, "\t", `\t`, "\n", `\n`)
	return r.Replace(s)
}
