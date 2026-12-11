package controller

import (
	"context"

	volrep "github.com/csi-addons/kubernetes-csi-addons/api/replication.storage/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/ramendr/mock-storage-operator/internal/volsync"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// DeleteReconciler handles VolumeGroupReplication deletion
type DeleteReconciler struct {
	client client.Client
	ctx    context.Context
	logger logr.Logger
	vgr    *volrep.VolumeGroupReplication
}

// NewDeleteReconciler creates a new DeleteReconciler
func NewDeleteReconciler(
	ctx context.Context,
	client client.Client,
	logger logr.Logger,
	vgr *volrep.VolumeGroupReplication,
) *DeleteReconciler {
	return &DeleteReconciler{
		client: client,
		ctx:    ctx,
		logger: logger,
		vgr:    vgr,
	}
}

// Reconcile handles the deletion of VolumeGroupReplication resources
func (r *DeleteReconciler) Reconcile() (ctrl.Result, error) {
	r.logger.Info("VolumeGroupReplication being deleted — cleaning up RS/RD/PVC resources by label")

	// Create VSHandler to delete resources by label
	vsHandler := volsync.NewVSHandler(r.ctx, r.client, r.logger, r.vgr, "")

	// Delete all ReplicationSources with the owner label, keeping track of which PVCs they protected
	rsKeys, err := r.deleteReplicationSources(vsHandler)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Delete all ReplicationDestinations with the owner label, same as above
	rdKeys, err := r.deleteReplicationDestinations(vsHandler)
	if err != nil {
		return ctrl.Result{}, err
	}

	// Handle PVC deletion based on replication state. The PVCs to act on come from the
	// RS/RD we just deleted, not from a PVC-side label lookup: Ramen's own VRG controller
	// clears the volumegroupreplication-owner label from the PVC as part of its own
	// PVC-unprotect step, which can already have happened by the time this VGR is deleted,
	// leaving a label-based PVC lookup empty and the PVC's finalizer stuck forever.
	if err := r.handlePVCDeletion(vsHandler, mergePVCKeys(rsKeys, rdKeys)); err != nil {
		return ctrl.Result{}, err
	}

	// Remove finalizer after cleanup
	if err := r.removeFinalizer(); err != nil {
		return ctrl.Result{}, err
	}

	r.logger.Info("VolumeGroupReplication deletion complete")
	return ctrl.Result{}, nil
}

// mergePVCKeys dedupes PVC identities coming from both the deleted ReplicationSources and
// ReplicationDestinations (a PVC normally only has one of the two, but this stays correct
// even if both existed briefly during a primary/secondary transition).
func mergePVCKeys(keySets ...[]types.NamespacedName) []types.NamespacedName {
	seen := make(map[types.NamespacedName]struct{})
	merged := make([]types.NamespacedName, 0)
	for _, keys := range keySets {
		for _, key := range keys {
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			merged = append(merged, key)
		}
	}
	return merged
}

// deleteReplicationSources deletes all ReplicationSources with the owner label, returning
// the PVC identities they protected (name/namespace match the ReplicationSource's own).
func (r *DeleteReconciler) deleteReplicationSources(vsHandler *volsync.VSHandler) ([]types.NamespacedName, error) {
	keys, err := vsHandler.DeleteRSByLabel()
	if err != nil {
		r.logger.Error(err, "Failed to delete ReplicationSources by label")
		return nil, err
	}
	r.logger.Info("Successfully deleted ReplicationSources")
	return keys, nil
}

// deleteReplicationDestinations deletes all ReplicationDestinations with the owner label,
// returning the PVC identities they protected (name/namespace match the RD's own).
func (r *DeleteReconciler) deleteReplicationDestinations(vsHandler *volsync.VSHandler) ([]types.NamespacedName, error) {
	keys, err := vsHandler.DeleteRDByLabel()
	if err != nil {
		r.logger.Error(err, "Failed to delete ReplicationDestinations by label")
		return nil, err
	}
	r.logger.Info("Successfully deleted ReplicationDestinations")
	return keys, nil
}

// handlePVCDeletion handles PVC deletion based on replication state
// For secondary VGRs: delete PVCs
// For primary VGRs: only remove finalizers (let Ramen handle PVC lifecycle)
func (r *DeleteReconciler) handlePVCDeletion(vsHandler *volsync.VSHandler, pvcKeys []types.NamespacedName) error {
	if r.vgr.Spec.ReplicationState == volrep.Secondary {
		return r.deletePVCs(vsHandler, pvcKeys)
	}
	return r.removePVCFinalizers(vsHandler, pvcKeys)
}

// deletePVCs deletes the given PVCs (secondary only)
func (r *DeleteReconciler) deletePVCs(vsHandler *volsync.VSHandler, pvcKeys []types.NamespacedName) error {
	r.logger.Info("Deleting PVCs for secondary VGR")
	if err := vsHandler.DeletePVCs(pvcKeys); err != nil {
		r.logger.Error(err, "Failed to delete PVCs")
		return err
	}
	r.logger.Info("Successfully deleted PVCs")
	return nil
}

// removePVCFinalizers removes finalizers from the given PVCs (primary only)
func (r *DeleteReconciler) removePVCFinalizers(vsHandler *volsync.VSHandler, pvcKeys []types.NamespacedName) error {
	r.logger.Info("Skipping PVC deletion during VGR delete because replication state is not secondary; removing PVC finalizers instead",
		"replicationState", r.vgr.Spec.ReplicationState)

	if err := vsHandler.RemoveFinalizersFromPVCs(pvcKeys); err != nil {
		r.logger.Error(err, "Failed to remove PVC finalizers")
		return err
	}
	r.logger.Info("Successfully removed PVC finalizers")
	return nil
}

// removeFinalizer removes the VGR finalizer after cleanup
func (r *DeleteReconciler) removeFinalizer() error {
	controllerutil.RemoveFinalizer(r.vgr, vgrFinalizer)
	if err := r.client.Update(r.ctx, r.vgr); err != nil {
		if errors.IsNotFound(err) {
			// VGR already deleted, this is fine
			return nil
		}
		r.logger.Error(err, "Failed to remove finalizer")
		return err
	}
	r.logger.Info("Successfully removed finalizer")
	return nil
}
