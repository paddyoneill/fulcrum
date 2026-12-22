package controller

import (
	"context"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type ClusterReconciler struct {
	client.Client
	ClusterId string
}

func (r *ClusterReconciler) Reconcile(ctx context.Context, req struct{}) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	log.Info("Got request for cluster")
	return ctrl.Result{}, nil
}
