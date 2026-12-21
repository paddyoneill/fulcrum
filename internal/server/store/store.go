package store

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

var (
	ErrNotFound   = errors.New("cluster not found")
	ErrIdConflict = errors.New("cluster with id already exists")
)

type Store interface {
	// Create adds the new cluster to the store, and returns its ID.
	Create(ctx context.Context, name string) (uuid.UUID, error)
	// Delete removes a cluster from the store. Not found is treated as success.
	Delete(ctx context.Context, id uuid.UUID) error
	// Get returns the cluster for the given id, or an ErrNotFound if it doesn't exist.
	Get(ctx context.Context, id uuid.UUID) (Cluster, error)
	// List returns a slice of all clusters in the store.
	List(ctx context.Context) ([]Cluster, error)
}

type Cluster struct {
	Id   uuid.UUID `db:"id"`
	Name string    `db:"name"`
}
