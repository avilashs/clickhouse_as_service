// basalt-worker runs the Temporal workflows and activities, plus the pending-operation sweeper.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"github.com/avilashs/clickhouse_as_service/internal/backup"
	"github.com/avilashs/clickhouse_as_service/internal/config"
	"github.com/avilashs/clickhouse_as_service/internal/engine"
	"github.com/avilashs/clickhouse_as_service/internal/engine/clickhouse"
	"github.com/avilashs/clickhouse_as_service/internal/objectstore"
	"github.com/avilashs/clickhouse_as_service/internal/secrets"
	"github.com/avilashs/clickhouse_as_service/internal/store"
	"github.com/avilashs/clickhouse_as_service/internal/workflows"
)

func envDuration(k string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(os.Getenv(k)); err == nil {
		return d
	}
	return def
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	st, err := store.Open(ctx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer st.Close()
	if err := st.Migrate(ctx); err != nil {
		return err
	}
	sec, err := secrets.NewFileStore(cfg.SecretsDir)
	if err != nil {
		return err
	}
	tc, err := client.Dial(client.Options{HostPort: cfg.TemporalHost})
	if err != nil {
		return err
	}
	defer tc.Close()

	acts := &workflows.Activities{Store: st, Secrets: sec, Engines: map[string]engine.Engine{"clickhouse": clickhouse.Engine{}}}
	if cfg.Cell.Storage.Object != nil {
		prov, err := objectStoreProvisioner(ctx, cfg, sec)
		if err != nil {
			return err
		}
		acts.ObjectStore = prov
	}
	var objs backup.Objects
	if t := cfg.Cell.Backup; t != nil {
		bc := cfg.Backup
		var prov backup.Provider = backup.Static{} // the key itself lives in the secret store (workflows.BackupAccessKeySecret)
		if bc.STSEndpoint != "" {
			prov = backup.STS{Endpoint: bc.STSEndpoint, AccessKey: bc.AccessKey, SecretKey: bc.SecretKey, RoleARN: bc.STSRoleARN, Region: bc.STSRegion, Bucket: t.Bucket}
		}
		if bc.AccessKey != "" {
			o, err := backup.NewS3(t.ControlPlaneEndpoint, t.Secure, bc.AccessKey, bc.SecretKey, t.Bucket)
			if err != nil {
				return err
			}
			objs = o
		} else {
			log.Warn("BASALT_BACKUP_ACCESS_KEY is not set: backup sizes are not recorded and retention cannot delete objects")
		}
		acts.Backup = &workflows.BackupSupport{Provider: prov, Objects: objs, Temporal: tc, VerifySize: bc.VerifySize}
	}
	w := worker.New(tc, workflows.TaskQueue, worker.Options{})
	w.RegisterWorkflow(workflows.CreateCluster)
	w.RegisterWorkflow(workflows.DeleteCluster)
	w.RegisterWorkflow(workflows.UpdateCluster)
	w.RegisterWorkflow(workflows.BackupCluster)
	w.RegisterWorkflow(workflows.RestoreCluster)
	w.RegisterWorkflow(workflows.VerifyBackup)
	w.RegisterWorkflow(workflows.RotateStorageCredentials)
	w.RegisterActivity(acts)

	sched := workflows.Schedule{Tick: envDuration("BASALT_SCHEDULER_TICK", 30*time.Second)}
	if acts.Backup != nil {
		bc := cfg.Backup
		sched.Interval, sched.FullEvery, sched.Retention, sched.VerifyInterval = bc.Interval, bc.FullEvery, bc.Retention, bc.VerifyInterval
	} else {
		objs = nil
	}
	if acts.ObjectStore != nil {
		sched.RotationInterval = cfg.ObjectStore.KeyRotationInterval
	}
	if sched.Interval > 0 || sched.VerifyInterval > 0 || objs != nil || sched.RotationInterval > 0 {
		go workflows.RunScheduler(ctx, log, st, tc, objs, sched)
	}
	go sweep(ctx, log, st, tc)
	go healthSync(ctx, log, st, acts.Engines)
	log.Info("worker started", "taskQueue", workflows.TaskQueue)
	return w.Run(worker.InterruptCh())
}

// sweep starts workflows for operations left PENDING (e.g. the API crashed after committing
// the operation but before starting its workflow). Start is idempotent per cluster.
func sweep(ctx context.Context, log *slog.Logger, st *store.Store, tc client.Client) {
	t := time.NewTicker(15 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		ops, err := st.PendingOperations(ctx, 15*time.Second)
		if err != nil {
			log.Warn("sweep", "err", err)
			continue
		}
		for _, op := range ops {
			if err := workflows.Start(ctx, tc, op); err != nil {
				log.Warn("sweep start", "operation", op.ID, "err", err)
			} else {
				log.Info("sweep started pending operation", "operation", op.ID)
			}
		}
	}
}

// healthSync keeps ACTIVE and DEGRADED in step with what the cell agents observe.
func healthSync(ctx context.Context, log *slog.Logger, st *store.Store, engines map[string]engine.Engine) {
	t := time.NewTicker(10 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if _, err := workflows.SyncHealth(ctx, st, engines, time.Now(), log); err != nil {
			log.Warn("health sync", "err", err)
		}
	}
}

// objectStoreProvisioner builds what creates and deletes object-storage clusters' buckets (ADR-0009).
func objectStoreProvisioner(ctx context.Context, cfg config.Config, sec secrets.Store) (objectstore.Provisioner, error) {
	oc := cfg.ObjectStore
	prefix := cfg.Cell.Storage.Object.BucketPrefix
	switch oc.Provisioner {
	case "garage":
		tok, err := sec.Get(ctx, objectstore.GarageAdminTokenSecret)
		if err != nil {
			return nil, fmt.Errorf("garage admin token (secret %s): %w", objectstore.GarageAdminTokenSecret, err)
		}
		if oc.AdminEndpoint == "" || oc.ControlEndpoint == "" {
			return nil, fmt.Errorf("BASALT_OBJECT_ADMIN_ENDPOINT and BASALT_OBJECT_CONTROL_ENDPOINT are required for the garage provisioner")
		}
		return objectstore.Garage{AdminEndpoint: oc.AdminEndpoint, AdminToken: tok, S3Endpoint: oc.ControlEndpoint, BucketPrefix: prefix}, nil
	case "azure":
		if oc.AzureStorageAccountID == "" {
			return nil, fmt.Errorf("BASALT_OBJECT_AZURE_ACCOUNT_ID is required for the azure provisioner")
		}
		// ARM authentication comes from the environment (a managed identity's token in a real
		// deployment; the sandbox's network proxy here). Token stays nil.
		az := objectstore.Azure{StorageAccountID: oc.AzureStorageAccountID, BucketPrefix: prefix}
		if oc.KeyRotationInterval > 0 {
			// a replaced SAS cannot be revoked: it lasts three rotation intervals, not a year
			az.SASLifetime = 3 * oc.KeyRotationInterval
		}
		return az, nil
	case "aws":
		// credentials from the SDK's default chain: IRSA or EKS Pod Identity, an instance role, or
		// the environment; the identity needs deploy/aws/control-plane-policy.json
		return objectstore.NewAWS(ctx, cfg.Cell.Storage.Object.Region, prefix, oc.AWSIAMPath, oc.AWSPermissionsBoundary, oc.AWSAPIEndpoint)
	}
	return nil, fmt.Errorf("unknown BASALT_OBJECT_PROVISIONER %q", oc.Provisioner)
}
