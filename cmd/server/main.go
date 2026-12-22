package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/paddyoneill/fulcrum/internal/grpcapi/v1"
	"github.com/paddyoneill/fulcrum/internal/httpapi"
	"github.com/paddyoneill/fulcrum/internal/store"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
)

const searchPath = "public_01_create_cluster_table"

func main() {
	var pgHost string
	var pgUser string
	var pgPassword string
	var pgDatabase string
	var pgRequireSSL bool
	flag.StringVar(&pgHost, "pg-host", "", "PostgreSQL host")
	flag.StringVar(&pgUser, "pg-user", "postgres", "PostgreSQL user")
	flag.StringVar(&pgPassword, "pg-password", "", "PostgreSQL password")
	flag.StringVar(&pgDatabase, "pg-database", "postgres", "PostgreSQL database")
	flag.BoolVar(&pgRequireSSL, "pg-require-ssl", false, "Require SSL for PostgreSQL connections")
	flag.Parse()

	pgCfg := store.PostgresConfig{
		Host:       pgHost,
		User:       pgUser,
		Password:   pgPassword,
		Database:   pgDatabase,
		SearchPath: searchPath,
		SSL:        pgRequireSSL,
	}

	if err := run(pgCfg); err != nil {
		log.Fatal(err)
	}
}

func run(pgConfig store.PostgresConfig) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s, err := store.NewPostgres(ctx, pgConfig)
	if err != nil {
		return err
	}
	defer s.Close()

	return runServers(ctx, s, s)
}

func runServers(ctx context.Context, s store.Store, rs store.RevisionsSource) error {
	listener, err := net.Listen("tcp", "localhost:50051")
	if err != nil {
		return fmt.Errorf("listen for gRPC: %w", err)
	}

	httpServer := newHTTPServer(s)
	clustersServiceServer := grpcapi.NewServer(s, rs)
	grpcServer := grpc.NewServer()
	grpcapi.RegisterClustersServiceServer(grpcServer, clustersServiceServer)
	errs, ctx := errgroup.WithContext(ctx)

	errs.Go(func() error {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve HTTP: %w", err)
		}
		return nil
	})

	errs.Go(func() error {
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("serve gRPC: %w", err)
		}
		return nil
	})

	errs.Go(func() error {
		err := rs.ListenRevisions(ctx, clustersServiceServer.PublishRevision)
		if ctx.Err() != nil && (err == nil || errors.Is(err, ctx.Err())) {
			return nil
		}
		if err == nil {
			return errors.New("cluster revision listener stopped unexpectedly")
		}
		return fmt.Errorf("cluster revision listener: %w", err)
	})

	errs.Go(func() error {
		<-ctx.Done()

		grpcServer.Stop()

		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shut down HTTP: %w", errors.Join(err, httpServer.Close()))
		}
		return nil
	})

	return errs.Wait()
}

func newHTTPServer(s store.Store) *http.Server {
	handler := httpapi.NewStrictHandlerWithOptions(
		&httpapi.Server{Store: s},
		nil,
		httpapi.StrictHTTPServerOptions{
			RequestErrorHandlerFunc: handleInvalidRequest,
			ResponseErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
				slog.ErrorContext(r.Context(), "API request failed",
					"method", r.Method,
					"path", r.URL.Path,
					"error", err,
				)

				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				if err := json.NewEncoder(w).Encode(httpapi.Error{
					Message: "An unexpected error occurred.",
				}); err != nil {
					slog.ErrorContext(r.Context(), "write API error response", "error", err)
				}
			},
		},
	)

	return &http.Server{
		Addr: ":8080",
		Handler: httpapi.HandlerWithOptions(handler, httpapi.StdHTTPServerOptions{
			ErrorHandlerFunc: handleInvalidRequest,
		}),
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func handleInvalidRequest(w http.ResponseWriter, r *http.Request, _ error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)

	if err := json.NewEncoder(w).Encode(httpapi.Error{
		Message: "Malformed or invalid request.",
	}); err != nil {
		slog.ErrorContext(r.Context(), "write API error response", "error", err)
	}
}
