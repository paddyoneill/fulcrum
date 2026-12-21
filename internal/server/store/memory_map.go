package store

import (
	"context"
	"database/sql"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

const maxCreateAttempts = 3

type memoryMap struct {
	mu       sync.Mutex
	clusters []Cluster
}

var _ Store = (*memoryMap)(nil)

func NewMemoryMap() *memoryMap {
	return &memoryMap{
		clusters: make([]Cluster, 0),
	}
}

func (m *memoryMap) Create(_ context.Context, name string) (uuid.UUID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for range maxCreateAttempts {
		id := uuid.New()
		now := time.Now().UTC()

		if idx := slices.IndexFunc(m.clusters, func(c Cluster) bool {
			return c.Id == id
		}); idx == -1 {
			m.clusters = append(m.clusters,
				Cluster{
					Id:        id,
					Name:      name,
					CreatedAt: now,
					State:     ClusterStatePending,
					Revision:  1,
				})
			return id, nil
		}
	}

	return uuid.Nil, ErrIdConflict
}

func (m *memoryMap) Delete(_ context.Context, id uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	idx := slices.IndexFunc(m.clusters, func(c Cluster) bool {
		return c.Id == id
	})

	if idx == -1 ||
		m.clusters[idx].State == ClusterStateDeleting ||
		m.clusters[idx].State == ClusterStateDeleted {
		return nil
	}

	m.clusters[idx].DeletionRequestedAt = sql.NullTime{
		Time:  time.Now().UTC(),
		Valid: true,
	}
	m.clusters[idx].State = ClusterStateDeleting
	m.clusters[idx].Revision += 1

	return nil
}

func (m *memoryMap) Get(_ context.Context, id uuid.UUID) (Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	idx := slices.IndexFunc(m.clusters, func(c Cluster) bool {
		return c.Id == id
	})
	if idx == -1 {
		return Cluster{}, ErrNotFound
	}

	return m.clusters[idx], nil
}

func (m *memoryMap) List(_ context.Context) ([]Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	return slices.Clone(m.clusters), nil
}
