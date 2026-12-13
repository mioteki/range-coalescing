CREATE DATABASE IF NOT EXISTS bench;

CREATE TABLE IF NOT EXISTS bench.archive_entries (
    id UUID,
    parent_file_id UUID,
    zip_offset UInt64,
    size UInt64,
    scenario LowCardinality(String),
    gap_bytes UInt64,
    selected UInt8 DEFAULT 1
) ENGINE = MergeTree()
ORDER BY (scenario, parent_file_id, zip_offset);
