package workflows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"

	"github.com/avilashs/clickhouse_as_service/internal/engine"
	"github.com/avilashs/clickhouse_as_service/internal/engine/clickhouse"
	"github.com/avilashs/clickhouse_as_service/internal/model"
	"github.com/avilashs/clickhouse_as_service/internal/objectstore"
	"github.com/avilashs/clickhouse_as_service/internal/secrets"
	"github.com/avilashs/clickhouse_as_service/internal/store"
)

// Non-retryable error types: the workflow fails (and compensates) instead of retrying.
const (
	ErrTypeCapacity = "Capacity"
	ErrTypeInvalid  = "Invalid"
	ErrTypeTimeout  = "ConvergenceTimeout"
)

// Activities holds the dependencies of every activity. All activities are idempotent: each
// one can be retried after a worker crash at any point without creating duplicates.
type Activities struct {
	Store   *store.Store
	Secrets secrets.Store
	Engines map[string]engine.Engine
	// PollInterval for convergence waits (tests shorten it).
	PollInterval time.Duration
	// Backup is nil on a deployment without backup storage.
	Backup *BackupSupport
	// ObjectStore provisions object-storage clusters' buckets (nil: the cell offers no object storage).
	ObjectStore objectstore.Provisioner
}

// EnsureObjectStore gives an object-storage cluster its own bucket and credentials limited to it,
// and keeps the credentials in the secret store, where the rendered Secret refers to them (ADR-0009).
// Other clusters need nothing.
func (a *Activities) EnsureObjectStore(ctx context.Context, clusterID string) error {
	c, err := a.Store.GetCluster(ctx, "", clusterID)
	if err != nil {
		return err
	}
	if c.Spec.Backend() != model.StorageObject {
		return nil
	}
	if a.ObjectStore == nil {
		return temporal.NewNonRetryableApplicationError("this deployment has no object-store provisioner", ErrTypeInvalid, nil)
	}
	return provisionObjectCredentials(ctx, a.Secrets, a.ObjectStore, clusterID)
}

// DeleteObjectStore removes an object-storage cluster's objects, bucket and credentials. It runs
// only after the servers are gone, so nothing writes while the bucket is emptied.
func (a *Activities) DeleteObjectStore(ctx context.Context, clusterID string) error {
	c, err := a.Store.GetCluster(ctx, "", clusterID)
	if err != nil {
		return err
	}
	if c.Spec.Backend() != model.StorageObject {
		return nil
	}
	if a.ObjectStore == nil {
		return temporal.NewNonRetryableApplicationError("this deployment has no object-store provisioner", ErrTypeInvalid, nil)
	}
	err = a.ObjectStore.Delete(ctx, clusterID)
	if objectstore.IsPermanent(err) {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	return err
}

// objectCredentialsStored reports whether the cluster's credentials are all in the secret store:
// the key pair (S3) or the connection string (Azure).
func objectCredentialsStored(ctx context.Context, sec secrets.Store, clusterID string) bool {
	has := func(name string) bool { v, err := sec.Get(ctx, name); return err == nil && v != "" }
	return (has(model.ObjectAccessKeySecret(clusterID)) && has(model.ObjectSecretKeySecret(clusterID))) ||
		has(model.ObjectConnectionStringSecret(clusterID))
}

func (a *Activities) engineFor(c model.Cluster) (engine.Engine, error) {
	e, ok := a.Engines[c.Spec.Engine]
	if !ok {
		return nil, temporal.NewNonRetryableApplicationError("unknown engine "+c.Spec.Engine, ErrTypeInvalid, nil)
	}
	return e, nil
}

func (a *Activities) MarkOperationRunning(ctx context.Context, opID string) error {
	return a.Store.SetOperationState(ctx, opID, model.OpRunning, "")
}

type ReserveInput struct{ OperationID, ClusterID string }

// ReserveCapacity holds capacity in the cluster's cell before anything is provisioned.
func (a *Activities) ReserveCapacity(ctx context.Context, in ReserveInput) error {
	c, err := a.Store.GetCluster(ctx, "", in.ClusterID)
	if err != nil {
		return err
	}
	e, err := a.engineFor(c)
	if err != nil {
		return err
	}
	plan, err := e.PlanPlacement(c.Spec)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	if err := a.Store.Reserve(ctx, in.OperationID, c.CellID, c.ID, plan); err != nil {
		if errors.Is(err, store.ErrCapacity) {
			return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeCapacity, err)
		}
		return err
	}
	return nil
}

// EnsureClusterSecrets creates the cluster's credentials in the secret manager (get-or-create).
func (a *Activities) EnsureClusterSecrets(ctx context.Context, clusterID string) error {
	for _, name := range []string{
		clickhouse.DefaultPasswordSecret(clusterID),
		clickhouse.AdminPasswordSecret(clusterID),
	} {
		if _, err := a.Secrets.GetOrCreate(ctx, name, secrets.Password(32)); err != nil {
			return err
		}
	}
	return nil
}

type PublishInput struct {
	ClusterID string
	Tombstone bool
}

// PublishDesired renders the cluster and stores the payload for the cell agent. Rendering is
// pure and publishing an unchanged payload is a no-op, so retries return the same generation.
func (a *Activities) PublishDesired(ctx context.Context, in PublishInput) (int64, error) {
	c, err := a.Store.GetCluster(ctx, "", in.ClusterID)
	if err != nil {
		return 0, err
	}
	cell, _, err := a.Store.GetCell(ctx, c.CellID)
	if err != nil {
		return 0, err
	}
	var d engine.Desired
	if in.Tombstone {
		// a tombstone tells the agent to delete everything it created for the cluster
		d = engine.Desired{ClusterID: c.ID, Namespace: "ch-" + c.ID}
	} else {
		e, err := a.engineFor(c)
		if err != nil {
			return 0, err
		}
		d, err = e.Render(engine.RenderInput{Cluster: c, Cell: cell})
		if err != nil {
			return 0, temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
		}
	}
	payload, err := json.Marshal(d)
	if err != nil {
		return 0, err
	}
	return a.Store.PublishDesired(ctx, c.ID, c.CellID, payload, d.Hash(), in.Tombstone)
}

type WaitInput struct {
	ClusterID  string
	Generation int64
	Want       engine.Phase // PhaseReady or PhaseGone
	// Progress is the state shown to the tenant while waiting for PhaseReady (default CREATING;
	// updates use UPDATING so that a running update does not look like a creation).
	Progress model.ClusterState
}

// WaitForPhase polls the agent's reports until the cluster reaches the wanted phase. It
// heartbeats, so a worker crash is detected within the heartbeat timeout and the wait
// resumes on another worker. The overall deadline is the activity's StartToClose timeout.
func (a *Activities) WaitForPhase(ctx context.Context, in WaitInput) (engine.Health, error) {
	interval := a.PollInterval
	if interval == 0 {
		interval = 3 * time.Second
	}
	var lastReason string
	for {
		h, err := a.health(ctx, in)
		if err != nil {
			return h, err
		}
		activity.RecordHeartbeat(ctx, h)
		if h.Phase == in.Want {
			return h, nil
		}
		if in.Want == engine.PhaseReady && len(h.Reasons) > 0 && h.Reasons[0] != lastReason {
			lastReason = h.Reasons[0]
			// progress is visible to the tenant while the cluster converges
			progress := in.Progress
			if progress == "" {
				progress = model.ClusterCreating
			}
			_ = a.Store.SetClusterState(ctx, in.ClusterID, progress, truncate(lastReason, 300))
		}
		select {
		case <-ctx.Done():
			return h, temporal.NewApplicationError(fmt.Sprintf("cluster did not reach %s: %v", in.Want, h.Reasons), ErrTypeTimeout)
		case <-time.After(interval):
		}
	}
}

func (a *Activities) health(ctx context.Context, in WaitInput) (engine.Health, error) {
	obs, err := a.Store.GetObserved(ctx, in.ClusterID)
	if err != nil {
		return engine.Health{}, err
	}
	if in.Want == engine.PhaseGone {
		// gone = namespace deleted and, for dedicated clusters, its nodes returned to the cell
		if obs != nil && obs.AppliedGeneration >= in.Generation && !obs.NamespaceExists && obs.PoolNodes == 0 {
			return engine.Health{Phase: engine.PhaseGone}, nil
		}
		return engine.Health{Phase: engine.PhaseProgressing, Reasons: []string{"waiting for the agent to delete the namespace"}}, nil
	}
	row, err := a.Store.GetDesired(ctx, in.ClusterID)
	if err != nil {
		return engine.Health{}, err
	}
	var d engine.Desired
	if err := json.Unmarshal(row.Payload, &d); err != nil {
		return engine.Health{}, err
	}
	c, err := a.Store.GetCluster(ctx, "", in.ClusterID)
	if err != nil {
		return engine.Health{}, err
	}
	e, err := a.engineFor(c)
	if err != nil {
		return engine.Health{}, err
	}
	return e.Observe(d, in.Generation, obs), nil
}

type FinishInput struct{ OperationID, ClusterID string }

func (a *Activities) FinishCreate(ctx context.Context, in FinishInput) error {
	if err := a.Store.CommitReservation(ctx, in.OperationID); err != nil {
		return err
	}
	if err := a.Store.MarkClusterActive(ctx, in.ClusterID); err != nil {
		return err
	}
	_ = a.Store.Audit(ctx, "workflow", "cluster.created", in.ClusterID, in.OperationID, nil)
	return a.Store.SetOperationState(ctx, in.OperationID, model.OpSucceeded, "")
}

func (a *Activities) MarkDeleting(ctx context.Context, clusterID string) error {
	return a.Store.SetClusterState(ctx, clusterID, model.ClusterDeleting, "")
}

func (a *Activities) FinishDelete(ctx context.Context, in FinishInput) error {
	if err := a.Store.ReleaseClusterReservations(ctx, in.ClusterID); err != nil {
		return err
	}
	if err := a.Secrets.DeletePrefix(ctx, "clusters/"+in.ClusterID+"/"); err != nil {
		return err
	}
	if err := a.Store.ForgetDesired(ctx, in.ClusterID); err != nil {
		return err
	}
	if err := a.Store.MarkClusterDeleted(ctx, in.ClusterID); err != nil {
		return err
	}
	_ = a.Store.Audit(ctx, "workflow", "cluster.deleted", in.ClusterID, in.OperationID, nil)
	return a.Store.SetOperationState(ctx, in.OperationID, model.OpSucceeded, "")
}

type FailInput struct {
	OperationID, ClusterID, Message string
	ReleaseCapacity                 bool
}

// FailOperation is the end of a compensation path: the cluster is left FAILED (the tenant can
// delete it), capacity is released if nothing remains provisioned.
func (a *Activities) FailOperation(ctx context.Context, in FailInput) error {
	if in.ReleaseCapacity {
		if err := a.Store.ReleaseClusterReservations(ctx, in.ClusterID); err != nil {
			return err
		}
	}
	if err := a.Store.SetClusterState(ctx, in.ClusterID, model.ClusterFailed, truncate(in.Message, 300)); err != nil {
		return err
	}
	_ = a.Store.Audit(ctx, "workflow", "operation.failed", in.ClusterID, in.OperationID, map[string]any{"error": in.Message})
	return a.Store.SetOperationState(ctx, in.OperationID, model.OpFailed, truncate(in.Message, 1000))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// ReserveUpdateCapacity holds what an update adds to the cluster's current footprint (nothing
// for a version-only change). The reservation is swapped for the new plan in FinishUpdate.
func (a *Activities) ReserveUpdateCapacity(ctx context.Context, in ReserveInput) error {
	c, err := a.Store.GetCluster(ctx, "", in.ClusterID)
	if err != nil {
		return err
	}
	cur, err := a.Store.CurrentSpec(ctx, in.ClusterID)
	if err != nil {
		return err
	}
	e, err := a.engineFor(c)
	if err != nil {
		return err
	}
	next, err := e.PlanPlacement(c.Spec)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	old, err := e.PlanPlacement(cur)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	delta := engine.PlacementPlan{Pool: next.Pool}
	if d := next.MilliCPU - old.MilliCPU; d > 0 {
		delta.MilliCPU = d
	}
	if d := next.MemoryBytes - old.MemoryBytes; d > 0 {
		delta.MemoryBytes = d
	}
	if d := next.Pods - old.Pods; d > 0 {
		delta.Pods = d
	}
	if err := a.Store.Reserve(ctx, in.OperationID, c.CellID, c.ID, delta); err != nil {
		if errors.Is(err, store.ErrCapacity) {
			return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeCapacity, err)
		}
		return err
	}
	return nil
}

// RevertSpec points the cluster's desired spec back at the last one it reached.
func (a *Activities) RevertSpec(ctx context.Context, clusterID string) error {
	return a.Store.RevertToCurrentSpec(ctx, clusterID)
}

// FinishUpdate swaps the reservation for the new plan and makes the new spec the current one.
func (a *Activities) FinishUpdate(ctx context.Context, in FinishInput) error {
	c, err := a.Store.GetCluster(ctx, "", in.ClusterID)
	if err != nil {
		return err
	}
	e, err := a.engineFor(c)
	if err != nil {
		return err
	}
	plan, err := e.PlanPlacement(c.Spec)
	if err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	if err := a.Store.ReplaceClusterReservation(ctx, in.OperationID, c.CellID, c.ID, plan); err != nil {
		return err
	}
	if err := a.Store.MarkClusterActive(ctx, in.ClusterID); err != nil {
		return err
	}
	_ = a.Store.Audit(ctx, "workflow", "cluster.updated", in.ClusterID, in.OperationID, map[string]any{"size": c.Spec.Size, "version": c.Spec.ServerVersion, "replicas": c.Spec.ReplicasPerShard})
	return a.Store.SetOperationState(ctx, in.OperationID, model.OpSucceeded, "")
}

type FailUpdateInput struct {
	OperationID, ClusterID, Message string
	RolledBack                      bool
}

// FailUpdate ends a failed update. If the previous spec is running again the cluster is ACTIVE
// and the operation carries the reason; if not, the cluster is DEGRADED so that it is visible.
func (a *Activities) FailUpdate(ctx context.Context, in FailUpdateInput) error {
	if err := a.Store.ReleaseReservation(ctx, in.OperationID); err != nil {
		return err
	}
	if in.RolledBack {
		// whatever failed, the cluster's desired spec must be the one it last reached again
		if err := a.Store.RevertToCurrentSpec(ctx, in.ClusterID); err != nil {
			return err
		}
		if err := a.Store.FinishUpdateRollback(ctx, in.ClusterID); err != nil {
			return err
		}
	} else if err := a.Store.SetClusterState(ctx, in.ClusterID, model.ClusterDegraded, truncate(in.Message, 300)); err != nil {
		return err
	}
	_ = a.Store.Audit(ctx, "workflow", "operation.failed", in.ClusterID, in.OperationID, map[string]any{"error": in.Message})
	return a.Store.SetOperationState(ctx, in.OperationID, model.OpFailed, truncate(in.Message, 1000))
}

// provisionObjectCredentials runs the provisioner unless the cluster's credentials are already
// stored, and stores what it returns.
func provisionObjectCredentials(ctx context.Context, sec secrets.Store, p objectstore.Provisioner, clusterID string) error {
	// A previous attempt that stored a complete set of credentials finished: Ensure returns only
	// after the bucket and the credentials are in place. AWS shows a key's secret only when the
	// key is created, so Ensure makes a new key each time it runs; it must not run again once one
	// is stored, and a partial set (a crash between the two writes) is cleared first.
	if objectCredentialsStored(ctx, sec, clusterID) {
		return nil
	}
	if err := sec.DeletePrefix(ctx, "clusters/"+clusterID+"/object/"); err != nil {
		return err
	}
	cr, err := p.Ensure(ctx, clusterID)
	if objectstore.IsPermanent(err) {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	if err != nil {
		return err
	}
	set := map[string]string{
		model.ObjectAccessKeySecret(clusterID):        cr.AccessKey,
		model.ObjectSecretKeySecret(clusterID):        cr.SecretKey,
		model.ObjectConnectionStringSecret(clusterID): cr.ConnectionString,
	}
	for name, v := range set {
		if v == "" {
			continue
		}
		if _, err := sec.GetOrCreate(ctx, name, func() (string, error) { return v, nil }); err != nil {
			return err
		}
	}
	return nil
}
