package workflows

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"

	"github.com/avilashs/clickhouse_as_service/internal/engine"
	"github.com/avilashs/clickhouse_as_service/internal/model"
	"github.com/avilashs/clickhouse_as_service/internal/objectstore"
	"github.com/avilashs/clickhouse_as_service/internal/secrets"
	"github.com/avilashs/clickhouse_as_service/internal/store"
)

// ---------------------------------------------------------------- credential bookkeeping

// Object-store credentials live in generations (ADR-0009): generation 0 is created with the
// cluster, and each rotation stores the next one beside the current one before the cluster is
// switched over. A generation is complete when its key pair (S3) or connection string (Azure) is
// stored. Providers that show a secret only once (AWS) make new credentials on every call, so a
// complete generation is never provisioned again, and a partial one is cleared first.

func credentialsStored(ctx context.Context, sec secrets.Store, n model.ObjectSecretNames) bool {
	has := func(name string) bool { v, err := sec.Get(ctx, name); return err == nil && v != "" }
	return (has(n.AccessKey) && has(n.SecretKey)) || has(n.ConnectionString)
}

func readCredentials(ctx context.Context, sec secrets.Store, n model.ObjectSecretNames) (objectstore.Credentials, error) {
	var cr objectstore.Credentials
	get := func(name string) string { v, _ := sec.Get(ctx, name); return v }
	cr.AccessKey, cr.SecretKey, cr.ConnectionString = get(n.AccessKey), get(n.SecretKey), get(n.ConnectionString)
	if (cr.AccessKey == "" || cr.SecretKey == "") && cr.ConnectionString == "" {
		return cr, fmt.Errorf("credentials %s are not stored", n.AccessKey)
	}
	return cr, nil
}

func clearCredentials(ctx context.Context, sec secrets.Store, n model.ObjectSecretNames) error {
	for _, name := range n.All() {
		if err := sec.Delete(ctx, name); err != nil {
			return err
		}
	}
	return nil
}

func storeCredentials(ctx context.Context, sec secrets.Store, n model.ObjectSecretNames, cr objectstore.Credentials) error {
	for name, v := range map[string]string{n.AccessKey: cr.AccessKey, n.SecretKey: cr.SecretKey, n.ConnectionString: cr.ConnectionString} {
		if v == "" {
			continue
		}
		if _, err := sec.GetOrCreate(ctx, name, func() (string, error) { return v, nil }); err != nil {
			return err
		}
	}
	return nil
}

func providerError(err error) error {
	if objectstore.IsPermanent(err) {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	return err
}

// provisionObjectCredentials gives a new cluster its bucket and generation 0 of its credentials.
func provisionObjectCredentials(ctx context.Context, sec secrets.Store, p objectstore.Provisioner, clusterID string) error {
	names := model.ObjectSecrets(clusterID, 0)
	if credentialsStored(ctx, sec, names) {
		return nil
	}
	if err := clearCredentials(ctx, sec, names); err != nil {
		return err
	}
	cr, err := p.Ensure(ctx, clusterID)
	if err != nil {
		return providerError(err)
	}
	return storeCredentials(ctx, sec, names, cr)
}

// issueNextCredentials stores generation cur+1 beside generation cur, which keeps working.
func issueNextCredentials(ctx context.Context, sec secrets.Store, p objectstore.Provisioner, clusterID string, cur int64) error {
	next := model.ObjectSecrets(clusterID, cur+1)
	if credentialsStored(ctx, sec, next) {
		return nil
	}
	if err := clearCredentials(ctx, sec, next); err != nil {
		return err
	}
	current, err := readCredentials(ctx, sec, model.ObjectSecrets(clusterID, cur))
	if err != nil {
		return temporal.NewNonRetryableApplicationError(err.Error(), ErrTypeInvalid, err)
	}
	cr, err := p.Rotate(ctx, clusterID, current)
	if err != nil {
		return providerError(err)
	}
	return storeCredentials(ctx, sec, next, cr)
}

// revokeCredentials ends generation gen at the provider and forgets it. Forgotten credentials are
// not revoked again, so the provider call comes first.
func revokeCredentials(ctx context.Context, sec secrets.Store, p objectstore.Provisioner, clusterID string, gen int64) error {
	names := model.ObjectSecrets(clusterID, gen)
	if cr, err := readCredentials(ctx, sec, names); err == nil {
		if err := p.Revoke(ctx, clusterID, cr); err != nil {
			return providerError(err)
		}
	}
	return clearCredentials(ctx, sec, names)
}

// ---------------------------------------------------------------- activities

func (a *Activities) objectProvisioner(c model.Cluster) (objectstore.Provisioner, error) {
	if c.Spec.Backend() != model.StorageObject {
		return nil, temporal.NewNonRetryableApplicationError("cluster "+c.ID+" does not use object storage", ErrTypeInvalid, nil)
	}
	if a.ObjectStore == nil {
		return nil, temporal.NewNonRetryableApplicationError("this deployment has no object-store provisioner", ErrTypeInvalid, nil)
	}
	return a.ObjectStore, nil
}

// IssueNextObjectCredentials issues and stores the next generation of the cluster's credentials,
// and returns the current generation.
func (a *Activities) IssueNextObjectCredentials(ctx context.Context, clusterID string) (int64, error) {
	c, err := a.Store.GetCluster(ctx, "", clusterID)
	if err != nil {
		return 0, err
	}
	p, err := a.objectProvisioner(c)
	if err != nil {
		return 0, err
	}
	return c.ObjectKeyGeneration, issueNextCredentials(ctx, a.Secrets, p, clusterID, c.ObjectKeyGeneration)
}

type KeyGenerationInput struct {
	ClusterID string
	Gen       int64
}

// SelectObjectKeyGeneration makes the cluster's desired state refer to generation Gen.
func (a *Activities) SelectObjectKeyGeneration(ctx context.Context, in KeyGenerationInput) error {
	return a.Store.SetObjectKeyGeneration(ctx, in.ClusterID, in.Gen, nil)
}

// RevokeObjectCredentials ends generation Gen.
func (a *Activities) RevokeObjectCredentials(ctx context.Context, in KeyGenerationInput) error {
	c, err := a.Store.GetCluster(ctx, "", in.ClusterID)
	if err != nil {
		return err
	}
	p, err := a.objectProvisioner(c)
	if err != nil {
		return err
	}
	return revokeCredentials(ctx, a.Secrets, p, in.ClusterID, in.Gen)
}

type FinishRotationInput struct {
	OperationID, ClusterID string
	Gen                    int64
}

// FinishRotation records the new generation and its time, and ends the operation.
func (a *Activities) FinishRotation(ctx context.Context, in FinishRotationInput) error {
	now := time.Now().UTC()
	if err := a.Store.SetObjectKeyGeneration(ctx, in.ClusterID, in.Gen, &now); err != nil {
		return err
	}
	if err := a.Store.MarkClusterActive(ctx, in.ClusterID); err != nil {
		return err
	}
	_ = a.Store.Audit(ctx, "workflow", "cluster.storage_credentials_rotated", in.ClusterID, in.OperationID, map[string]any{"generation": in.Gen})
	return a.Store.SetOperationState(ctx, in.OperationID, model.OpSucceeded, "")
}

// FailRotation ends a failed rotation. RolledBack: the cluster runs on its previous credentials
// again (they were never revoked) and is ACTIVE; otherwise it is DEGRADED so that it is visible.
func (a *Activities) FailRotation(ctx context.Context, in FailUpdateInput) error {
	if in.RolledBack {
		if err := a.Store.MarkClusterActive(ctx, in.ClusterID); err != nil {
			return err
		}
	} else if err := a.Store.SetClusterState(ctx, in.ClusterID, model.ClusterDegraded, truncate(in.Message, 300)); err != nil {
		return err
	}
	_ = a.Store.Audit(ctx, "workflow", "operation.failed", in.ClusterID, in.OperationID, map[string]any{"error": in.Message})
	return a.Store.SetOperationState(ctx, in.OperationID, model.OpFailed, truncate(in.Message, 1000))
}

// ---------------------------------------------------------------- workflow

// RotateTimeout bounds issuing new credentials; AWS waits up to two minutes for a new key to work.
var RotateTimeout = 5 * time.Minute

// RotateStorageCredentials replaces an object cluster's store credentials without downtime for
// clusters with more than one replica:
//
//  1. issue generation N+1 while generation N keeps working;
//  2. point the desired state at N+1: the servers' Secret has a new name, so the operator restarts
//     the replicas one at a time and each starts with the new credentials (a pod cannot start with
//     the old ones: it waits for the new Secret);
//  3. wait until every replica runs and the cluster is healthy (servers check their object disk at
//     startup, so healthy means the new credentials work);
//  4. revoke generation N.
//
// If step 3 fails, generation N is published again (it still works), the new credentials are
// revoked, and the operation fails with the cluster ACTIVE on its old credentials.
func RotateStorageCredentials(ctx workflow.Context, in Input) error {
	sctx := shortOpts(ctx)
	if err := workflow.ExecuteActivity(sctx, a.MarkOperationRunning, in.OperationID).Get(ctx, nil); err != nil {
		return err
	}
	var cur int64
	ictx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: RotateTimeout, RetryPolicy: retry})
	if err := workflow.ExecuteActivity(ictx, a.IssueNextObjectCredentials, in.ClusterID).Get(ctx, &cur); err != nil {
		_ = workflow.ExecuteActivity(sctx, a.FailRotation, FailUpdateInput{in.OperationID, in.ClusterID, "issuing new storage credentials failed: " + errMessage(err), true}).Get(ctx, nil)
		return err
	}
	next := cur + 1
	err := workflow.ExecuteActivity(sctx, a.SelectObjectKeyGeneration, KeyGenerationInput{in.ClusterID, next}).Get(ctx, nil)
	if err == nil {
		var gen int64
		if err = workflow.ExecuteActivity(sctx, a.PublishDesired, PublishInput{ClusterID: in.ClusterID}).Get(ctx, &gen); err == nil {
			var h engine.Health
			err = workflow.ExecuteActivity(waitOpts(ctx, UpdateTimeout), a.WaitForPhase,
				WaitInput{ClusterID: in.ClusterID, Generation: gen, Want: engine.PhaseReady, Progress: model.ClusterUpdating}).Get(ctx, &h)
		}
	}
	if err != nil {
		rollbackRotation(ctx, in, cur, errMessage(err))
		return err
	}
	if err := workflow.ExecuteActivity(sctx, a.RevokeObjectCredentials, KeyGenerationInput{in.ClusterID, cur}).Get(ctx, nil); err != nil {
		_ = workflow.ExecuteActivity(sctx, a.FailRotation, FailUpdateInput{in.OperationID, in.ClusterID,
			fmt.Sprintf("the cluster runs on new storage credentials, but revoking the old ones failed: %s", errMessage(err)), true}).Get(ctx, nil)
		return err
	}
	return workflow.ExecuteActivity(sctx, a.FinishRotation, FinishRotationInput{in.OperationID, in.ClusterID, next}).Get(ctx, nil)
}

func rollbackRotation(ctx workflow.Context, in Input, cur int64, reason string) {
	dctx, _ := workflow.NewDisconnectedContext(ctx)
	sctx := shortOpts(dctx)
	rolledBack := false
	if err := workflow.ExecuteActivity(sctx, a.SelectObjectKeyGeneration, KeyGenerationInput{in.ClusterID, cur}).Get(dctx, nil); err == nil {
		var gen int64
		if err := workflow.ExecuteActivity(sctx, a.PublishDesired, PublishInput{ClusterID: in.ClusterID}).Get(dctx, &gen); err == nil {
			var h engine.Health
			if err := workflow.ExecuteActivity(waitOpts(dctx, RollbackTimeout), a.WaitForPhase,
				WaitInput{ClusterID: in.ClusterID, Generation: gen, Want: engine.PhaseReady, Progress: model.ClusterUpdating}).Get(dctx, &h); err == nil {
				rolledBack = true
			}
		}
	}
	msg := "storage credential rotation failed: " + reason
	if rolledBack {
		// nothing runs on the new credentials: end them
		if err := workflow.ExecuteActivity(sctx, a.RevokeObjectCredentials, KeyGenerationInput{in.ClusterID, cur + 1}).Get(dctx, nil); err != nil {
			msg += "; revoking the unused new credentials failed too: " + errMessage(err)
		}
		msg += " (the cluster runs on its previous credentials)"
	} else {
		msg += " (going back to the previous credentials did not converge either; the cluster needs attention)"
	}
	_ = workflow.ExecuteActivity(sctx, a.FailRotation, FailUpdateInput{in.OperationID, in.ClusterID, msg, rolledBack}).Get(dctx, nil)
}

// ---------------------------------------------------------------- starting a rotation

// ErrNotObjectCluster: only object-storage clusters have store credentials.
var ErrNotObjectCluster = errors.New("the cluster does not use object storage")

// StartRotationOperation records a rotation of the cluster's storage credentials and starts its
// workflow. The one-operation-per-cluster lock serialises it with every other change.
func StartRotationOperation(ctx context.Context, st *store.Store, tc client.Client, projectID, clusterID, key, hash string) (model.Operation, bool, error) {
	c, err := st.GetCluster(ctx, projectID, clusterID)
	if err != nil {
		return model.Operation{}, false, err
	}
	if c.Spec.Backend() != model.StorageObject {
		return model.Operation{}, false, ErrNotObjectCluster
	}
	if c.State != model.ClusterActive && c.State != model.ClusterDegraded {
		return model.Operation{}, false, fmt.Errorf("%w: the cluster is %s; credentials are rotated on an ACTIVE cluster", store.ErrConflict, c.State)
	}
	op := model.Operation{ID: model.NewID("o"), ProjectID: c.ProjectID, ClusterID: clusterID, Kind: model.OpRotateStorageCredentials,
		State: model.OpPending, CreatedAt: time.Now().UTC()}
	op, created, err := st.StartOperation(ctx, op, key, hash)
	if err != nil {
		return op, false, err
	}
	if created && tc != nil {
		_ = Start(ctx, tc, op) // the sweeper starts it if this fails
	}
	return op, created, nil
}

// rotationDue says whether a cluster's credentials are older than the rotation interval.
func rotationDue(c model.Cluster, interval time.Duration, now time.Time) bool {
	if interval <= 0 || c.Spec.Backend() != model.StorageObject || c.State != model.ClusterActive || c.ProjectID == model.ScratchProject {
		return false
	}
	issued := c.CreatedAt
	if c.ObjectKeyRotatedAt != nil {
		issued = *c.ObjectKeyRotatedAt
	}
	return now.Sub(issued) >= interval
}

func scheduleRotations(ctx context.Context, log *slog.Logger, st *store.Store, tc client.Client, interval time.Duration) error {
	clusters, err := st.ListServingClusters(ctx)
	if err != nil {
		return err
	}
	now := time.Now()
	for _, c := range clusters {
		if !rotationDue(c, interval, now) {
			continue
		}
		// one attempt per cluster and day: a failed rotation is tried again the next day
		key := fmt.Sprintf("sched-rotate-%s-%d", c.ID, now.Unix()/86400)
		op, created, err := StartRotationOperation(ctx, st, tc, c.ProjectID, c.ID, key, "scheduled")
		switch {
		case errors.Is(err, store.ErrConflict):
			log.Debug("scheduled credential rotation waits", "cluster", c.ID, "reason", err)
		case err != nil:
			log.Warn("scheduled credential rotation", "cluster", c.ID, "err", err)
		case created:
			log.Info("scheduled credential rotation started", "cluster", c.ID, "operation", op.ID)
		}
	}
	return nil
}
