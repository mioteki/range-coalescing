package store

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type PGStore struct {
	pool *pgxpool.Pool
}

func NewPGStore(ctx context.Context, dsn string) (*PGStore, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &PGStore{pool: pool}, nil
}

func (s *PGStore) Close() {
	s.pool.Close()
}

func (s *PGStore) TruncateArchives(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "TRUNCATE TABLE archives")
	return err
}

func (s *PGStore) InsertArchive(ctx context.Context, id uuid.UUID, size int64) error {
	_, err := s.pool.Exec(
		ctx,
		`INSERT INTO archives (id, size) VALUES ($1, $2)
		 ON CONFLICT (id) DO UPDATE SET size = EXCLUDED.size`,
		id,
		size,
	)
	return err
}

func (s *PGStore) GetArchiveSizes(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]int64, error) {
	if len(ids) == 0 {
		return map[uuid.UUID]int64{}, nil
	}
	rows, err := s.pool.Query(ctx, "SELECT id, size FROM archives WHERE id = ANY($1)", ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	res := make(map[uuid.UUID]int64, len(ids))
	for rows.Next() {
		var id uuid.UUID
		var size int64
		if err := rows.Scan(&id, &size); err != nil {
			return nil, err
		}
		res[id] = size
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(res) != len(ids) {
		return nil, fmt.Errorf("missing archive metadata in PostgreSQL: got %d of %d", len(res), len(ids))
	}
	return res, nil
}
