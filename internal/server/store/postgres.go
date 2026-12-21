package store

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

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
	_, err := p.db.Exec(ctx, `DELETE FROM clusters WHERE id = $1`, id)

	return err
}

func (p *postgres) Get(ctx context.Context, id uuid.UUID) (Cluster, error) {
	var c Cluster
	if err := p.db.QueryRow(ctx,
		`SELECT id, name FROM clusters WHERE id = $1`,
		id,
	).Scan(&c.Id, &c.Name); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Cluster{}, ErrNotFound
		}
		return Cluster{}, err
	}

	return c, nil
}

func (p *postgres) List(ctx context.Context) ([]Cluster, error) {
	rows, err := p.db.Query(ctx, `SELECT id, name FROM clusters`)
	if err != nil {
		return nil, err
	}

	return pgx.CollectRows(rows, pgx.RowToStructByName[Cluster])
}
