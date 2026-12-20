package server

import (
	"context"
	"errors"
	"fmt"

	"github.com/paddyoneill/fulcrum/internal/server/store"
)

type Server struct {
	Store store.Store
}

var _ StrictServerInterface = (*Server)(nil)

func (s *Server) CreateCluster(ctx context.Context, req CreateClusterRequestObject) (CreateClusterResponseObject, error) {
	id, err := s.Store.Create(ctx, req.Body.Name)

	if err != nil {
		return nil, fmt.Errorf("store cluster: %w", err)
	}

	return CreateCluster201JSONResponse{Id: id}, nil
}

func (s *Server) DeleteCluster(ctx context.Context, req DeleteClusterRequestObject) (DeleteClusterResponseObject, error) {
	if err := s.Store.Delete(ctx, req.Id); err != nil {
		return nil, fmt.Errorf("delete cluster: %w", err)
	}

	return DeleteCluster204Response{}, nil
}

func (s *Server) GetCluster(ctx context.Context, req GetClusterRequestObject) (GetClusterResponseObject, error) {
	cluster, err := s.Store.Get(ctx, req.Id)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			return nil, fmt.Errorf("get cluster: %w", err)
		}

		return GetCluster404JSONResponse{Message: fmt.Sprintf("cluster %q not found", req.Id)}, nil
	}

	return GetCluster200JSONResponse{Id: cluster.Id, Name: cluster.Name}, nil
}

func (s *Server) ListClusters(ctx context.Context, _ ListClustersRequestObject) (ListClustersResponseObject, error) {
	clusters, err := s.Store.List(ctx)
	if err != nil {
		return nil, fmt.Errorf("list clusters in store: %w", err)
	}

	body := make(ListClustersResponseJSONResponse, len(clusters))
	for i, cluster := range clusters {
		body[i] = Cluster{Id: cluster.Id, Name: cluster.Name}
	}

	return ListClusters200JSONResponse{body}, nil
}
