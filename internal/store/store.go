package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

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

type RevisionsSource interface {
	ListenRevisions(ctx context.Context, publish func(uuid.UUID, int64)) error
}

type ClusterState string

const (
	ClusterStatePending      ClusterState = "pending"
	ClusterStateProvisioning ClusterState = "provisioning"
	ClusterStateReady        ClusterState = "ready"
	ClusterStateDegraded     ClusterState = "degraded"
	ClusterStateDeleting     ClusterState = "deleting"
	ClusterStateDeleted      ClusterState = "deleted"
)

type Cluster struct {
	Id                  uuid.UUID    `db:"id"`
	Name                string       `db:"name"`
	CreatedAt           time.Time    `db:"created_at"`
	State               ClusterState `db:"state"`
	DeletionRequestedAt sql.NullTime `db:"deletion_requested_at"`
	Revision            int64        `db:"revision"`
}
