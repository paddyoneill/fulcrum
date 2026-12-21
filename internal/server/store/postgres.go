package store

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const selectClusters = `
    SELECT
        id,
        name,
        created_at,
        state,
        deletion_requested_at,
        revision
    FROM clusters
`

type postgres struct {
	db *pgxpool.Pool
}

var _ Store = (*postgres)(nil)

func NewPostgres(ctx context.Context, dns string) (*postgres, error) {
	pool, err := pgxpool.New(ctx, dns)
	if err != nil {
		return nil, err
	}
	return &postgres{db: pool}, nil
}

func (p *postgres) Create(ctx context.Context, name string) (uuid.UUID, error) {
	var id uuid.UUID
	if err := p.db.QueryRow(ctx, `
		INSERT INTO clusters (name)
		VALUES ($1)
		RETURNING id`,
		name,
	).Scan(&id); err != nil {
		return uuid.Nil, err
	}

	return id, nil
}

func (p *postgres) Delete(ctx context.Context, id uuid.UUID) error {
	_, err := p.db.Exec(ctx, `
		UPDATE clusters
		SET state = $2, deletion_requested_at = now(), revision = revision + 1
		WHERE id = $1 AND state NOT in ($2, $3)`,
		id,
		ClusterStateDeleting,
		ClusterStateDeleted,
	)

	return err
}

func (p *postgres) Get(ctx context.Context, id uuid.UUID) (Cluster, error) {
	rows, err := p.db.Query(ctx, selectClusters+`WHERE id = $1`, id)

	if err != nil {
		return Cluster{}, err
	}

	cluster, err := pgx.CollectExactlyOneRow(rows, pgx.RowToStructByName[Cluster])
	if errors.Is(err, pgx.ErrNoRows) {
		return Cluster{}, ErrNotFound
	}
	return cluster, err
}

func (p *postgres) List(ctx context.Context) ([]Cluster, error) {
	rows, err := p.db.Query(ctx, selectClusters)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowToStructByName[Cluster])
}
