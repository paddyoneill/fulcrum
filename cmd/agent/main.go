package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"log/slog"

	"github.com/go-logr/logr"
	"github.com/paddyoneill/fulcrum/internal/controller"
	"github.com/paddyoneill/fulcrum/internal/grpcapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	var clusterID string
	flag.StringVar(&clusterID, "cluster-id", "", "ID of cluster to watch")
	flag.Parse()

	ctrl.SetLogger(logr.FromSlogHandler(slog.Default().Handler()))
	config, err := ctrl.GetConfig()
	if err != nil {
		return fmt.Errorf("load Kubernetes configuration: %w", err)
	}
	mgr, err := ctrl.NewManager(config, ctrl.Options{
		LeaderElection: false,
		Metrics:        metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		return fmt.Errorf("create controller manager: %w", err)
	}

	updates := make(chan event.TypedGenericEvent[struct{}], 1)

	revisionSource := source.TypedChannel(updates,
		handler.TypedEnqueueRequestsFromMapFunc(
			func(_ context.Context, key struct{}) []struct{} {
				return []struct{}{key}
			},
		),
	)

	if err := builder.
		TypedControllerManagedBy[struct{}](mgr).
		Named("cluster-controller").
		WatchesRawSource(revisionSource).
		Complete(&controller.ClusterReconciler{
			Client:    mgr.GetClient(),
			ClusterId: clusterID,
		}); err != nil {
		return fmt.Errorf("register cluster controller: %w", err)
	}

	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("create gRPC client: %w", err)
	}
	defer conn.Close()

	grpcClient := grpcapi.NewClustersServiceClient(conn)
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		return watchRevisions(ctx, grpcClient, clusterID, updates)
	})); err != nil {
		return fmt.Errorf("register cluster watch: %w", err)
	}

	return mgr.Start(ctrl.SetupSignalHandler())
}

func watchRevisions(ctx context.Context, client grpcapi.ClustersServiceClient, clusterID string, updates chan<- event.TypedGenericEvent[struct{}]) error {
	stream, err := client.Watch(ctx, &grpcapi.WatchRequest{ClusterId: clusterID})
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("start cluster watch: %w", err)
	}

	for {
		resp, err := stream.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("receive cluster revision: %w", err)
		}
		slog.Info("received cluster revision", "clusterID", clusterID, "revision", resp.GetRevision())
		select {
		case updates <- event.TypedGenericEvent[struct{}]{}:
		case <-ctx.Done():
			return nil
		}
	}
}
