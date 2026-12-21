package grpcapi

import (
	"errors"
	"log/slog"
	"sync"

	"github.com/google/uuid"
	"github.com/paddyoneill/fulcrum/internal/store"
	grpc "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	UnimplementedClustersServiceServer
	store           store.Store
	revisionsSource store.RevisionsSource

	watchMu  sync.Mutex
	watchers map[uuid.UUID]map[chan int64]struct{}
}

func NewServer(clusterStore store.Store, revisionsSource store.RevisionsSource) *Server {
	return &Server{store: clusterStore, revisionsSource: revisionsSource}
}

func (s *Server) Watch(req *WatchRequest, resp grpc.ServerStreamingServer[WatchResponse]) error {
	id, err := uuid.Parse(req.GetClusterId())
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "watch: parse id: %s", err.Error())
	}

	ctx := resp.Context()
	updates, unsubscribe := s.subscribeRevisions(id)
	defer unsubscribe()

	cluster, err := s.store.Get(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		return status.Error(codes.NotFound, err.Error())
	}
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if err != nil {
		slog.Error("watch: get cluster: unexpected error", "error", err)
		return status.Error(codes.Internal, "watch: failed to get cluster from store")
	}

	lastSent := cluster.Revision
	if err := resp.Send(&WatchResponse{Revision: lastSent}); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case revision := <-updates:
			if revision <= lastSent {
				continue
			}
			if err := resp.Send(&WatchResponse{Revision: revision}); err != nil {
				return err
			}
			lastSent = revision
		}
	}
}

func (s *Server) subscribeRevisions(id uuid.UUID) (<-chan int64, func()) {
	updates := make(chan int64, 1)
	s.watchMu.Lock()
	if s.watchers == nil {
		s.watchers = make(map[uuid.UUID]map[chan int64]struct{})
	}
	if s.watchers[id] == nil {
		s.watchers[id] = make(map[chan int64]struct{})
	}
	s.watchers[id][updates] = struct{}{}
	s.watchMu.Unlock()

	unsub := func() {
		s.watchMu.Lock()
		defer s.watchMu.Unlock()
		delete(s.watchers[id], updates)
		if len(s.watchers[id]) == 0 {
			delete(s.watchers, id)
		}
	}

	return updates, unsub
}

func (s *Server) PublishRevision(id uuid.UUID, revision int64) {
	s.watchMu.Lock()
	defer s.watchMu.Unlock()

	for updates := range s.watchers[id] {
		latest := revision
		select {
		case pending := <-updates:
			latest = max(latest, pending)
		default:
		}

		updates <- latest
	}
}
