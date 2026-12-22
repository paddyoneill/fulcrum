package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const clusterRevisionsChannel = "cluster_revisions"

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

type PostgresConfig struct {
	Host       string
	Database   string
	User       string
	Password   string
	SearchPath string
	SSL        bool
}

func (p PostgresConfig) connectionString() string {
	connString := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(p.User, p.Password),
		Host:   p.Host,
		Path:   "/" + p.Database,
	}

	queries := []string{}
	sslMode := "disable"
	if p.SSL {
		sslMode = "require"
	}
	queries = append(queries, "sslmode="+sslMode)

	connString.RawQuery = strings.Join(queries, "&")

	return connString.String()
}

type postgres struct {
	db *pgxpool.Pool
}

var (
	_ Store           = (*postgres)(nil)
	_ RevisionsSource = (*postgres)(nil)
)

func NewPostgres(ctx context.Context, cfg PostgresConfig) (*postgres, error) {
	poolConfig, err := pgxpool.ParseConfig(cfg.connectionString())
	if err != nil {
		return nil, err
	}

	poolConfig.ConnConfig.RuntimeParams["search_path"] = cfg.SearchPath
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, err
	}

	return &postgres{db: pool}, nil
}

func (p *postgres) Close() {
	p.db.Close()
}

func (p *postgres) Create(ctx context.Context, name string) (uuid.UUID, error) {
	rows, err := p.db.Query(ctx, `
		INSERT INTO clusters (name)
		VALUES ($1)
		RETURNING id
	`, name)
	if err != nil {
		return uuid.Nil, err
	}

	id, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return uuid.Nil, err
	}

	return id, nil
}

func (p *postgres) Delete(ctx context.Context, id uuid.UUID) error {
	return pgx.BeginTxFunc(ctx, p.db, pgx.TxOptions{}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			UPDATE clusters
			SET
				state = $2,
				deletion_requested_at = now(),
				revision = revision + 1
			WHERE id = $1
				AND state NOT IN ($2, $3)
			RETURNING revision
		`, id, ClusterStateDeleting, ClusterStateDeleted)
		if err != nil {
			return err
		}

		revision, err := pgx.CollectExactlyOneRow(rows, pgx.RowTo[int64])
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}

		_, err = tx.Exec(ctx, `
			SELECT pg_notify(
				$1,
				json_build_object(
					'cluster_id', $2::uuid,
					'revision', $3::bigint
				)::text
			)
		`, clusterRevisionsChannel, id, revision)
		return err
	})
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

// ListenRevisions forwards committed cluster revisions until the context or connection ends.
func (p *postgres) ListenRevisions(ctx context.Context, publish func(uuid.UUID, int64)) error {
	conn, err := pgx.ConnectConfig(ctx, p.db.Config().ConnConfig)
	if err != nil {
		return fmt.Errorf("connect cluster revision listener: %w", err)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()

	if _, err := conn.Exec(ctx, "LISTEN "+clusterRevisionsChannel); err != nil {
		return fmt.Errorf("listen for cluster revisions: %w", err)
	}

	for {
		notification, err := conn.WaitForNotification(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			return fmt.Errorf("wait for cluster revision: %w", err)
		}

		var update struct {
			ClusterID uuid.UUID `json:"cluster_id"`
			Revision  int64     `json:"revision"`
		}
		if err := json.Unmarshal([]byte(notification.Payload), &update); err != nil {
			slog.WarnContext(ctx, "invalid cluster revision notification", "error", err)
			continue
		}
		if update.ClusterID == uuid.Nil || update.Revision < 1 {
			slog.WarnContext(ctx, "cluster revision notification has no valid ID or revision")
			continue
		}
		publish(update.ClusterID, update.Revision)
	}
}
