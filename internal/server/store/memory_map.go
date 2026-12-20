package store

import (
	"context"
	"sync"

	"github.com/google/uuid"
)

const maxCreateAttempts = 3

type memoryMap struct {
	mu       sync.Mutex
	clusters map[uuid.UUID]string
}

var _ Store = (*memoryMap)(nil)

func NewMemoryMap() *memoryMap {
	return &memoryMap{
		clusters: make(map[uuid.UUID]string),
	}
}

func (m *memoryMap) Create(_ context.Context, name string) (uuid.UUID, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for range maxCreateAttempts {
		id := uuid.New()

		if _, exists := m.clusters[id]; !exists {
			m.clusters[id] = name
			return id, nil
		}
	}

	return uuid.Nil, ErrIdConflict
}

func (m *memoryMap) Delete(_ context.Context, id uuid.UUID) error {
	m.mu.Lock()
	delete(m.clusters, id)
	m.mu.Unlock()

	return nil
}

func (m *memoryMap) Get(_ context.Context, id uuid.UUID) (Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	name, found := m.clusters[id]
	if !found {
		return Cluster{}, ErrNotFound
	}

	return Cluster{Id: id, Name: name}, nil
}

func (m *memoryMap) List(_ context.Context) ([]Cluster, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	clusterList := make([]Cluster, 0)
	for id, name := range m.clusters {
		clusterList = append(clusterList, Cluster{Id: id, Name: name})
	}

	return clusterList, nil
}
