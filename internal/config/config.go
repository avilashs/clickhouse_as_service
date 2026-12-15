// Package config reads control-plane configuration from the environment.
package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/avilashs/clickhouse_as_service/internal/model"
	"github.com/avilashs/clickhouse_as_service/internal/store"
)

type Config struct {
	PostgresDSN  string
	TemporalHost string
	SecretsDir   string
	Listen       string
	Tokens       map[string]string // bearer token -> project
	Cell         model.Cell
	CellToken    string
	CellCapacity []store.CellCapacity
	MaxClusters  int
	Backup       BackupConfig
	ObjectStore  ObjectStoreConfig
}

// ObjectStoreConfig says how the control plane provisions each object-storage cluster's bucket and
// credentials (ADR-0009). The servers' view of the store is Cell.Storage.Object.
type ObjectStoreConfig struct {
	// Provisioner: "garage" (local fixture, admin API), "azure" (ARM: one container per cluster in
	// AzureStorageAccountID, with a container SAS) or "aws" (an S3 bucket and an IAM user per cluster).
	Provisioner string
	// Garage: admin API base URL and the S3 endpoint the control plane uses to empty a bucket. The
	// admin token is read from the secret store (objectstore.GarageAdminTokenSecret).
	AdminEndpoint, ControlEndpoint string
	// Azure: the storage account's ARM resource id.
	AzureStorageAccountID string
	// AWS: the region comes from Cell.Storage.Object.Region and credentials from the SDK's default
	// chain. Users are created under AWSIAMPath, with AWSPermissionsBoundary when set.
	// AWSAPIEndpoint replaces the AWS endpoints (tests against an emulator only).
	AWSIAMPath, AWSPermissionsBoundary, AWSAPIEndpoint string
	// KeyRotationInterval: each object cluster's store credentials are replaced when older than
	// this (0: never). Azure SAS tokens are issued for three intervals, since a replaced SAS cannot
	// be revoked and stays valid until it expires.
	KeyRotationInterval time.Duration
}

// BackupConfig describes the cell's backup storage and the schedules around it. Backups are off
// unless BASALT_BACKUP_URL is set.
type BackupConfig struct {
	// Credentials: a static key (local fixture; stored as secrets, never in the environment of
	// the cell agent) or STS.
	STSEndpoint, STSRoleARN, STSRegion string
	AccessKey, SecretKey               string        // the control plane's own identity for STS and retention
	Interval                           time.Duration // scheduled backups per cluster (0: off)
	FullEvery                          int           // every Nth scheduled backup is a full one
	Retention                          time.Duration // backups older than this are deleted when nothing depends on them
	VerifyInterval                     time.Duration // restore verification per cluster (0: off)
	VerifySize                         string
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envInt(k string, def int64) int64 {
	if v := os.Getenv(k); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err == nil {
			return n
		}
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

func Load() (Config, error) {
	c := Config{
		PostgresDSN:  env("BASALT_PG_DSN", "postgres://basalt:basalt@127.0.0.1:5432/basalt?sslmode=disable"),
		TemporalHost: env("BASALT_TEMPORAL", "127.0.0.1:7233"),
		SecretsDir:   env("BASALT_SECRETS_DIR", "/var/lib/basalt/secrets"),
		Listen:       env("BASALT_LISTEN", "0.0.0.0:8080"),
		Tokens:       map[string]string{},
		Cell: model.Cell{
			ID: env("BASALT_CELL_ID", "cell1"), Region: env("BASALT_CELL_REGION", "local"), State: "ACTIVE",
			Profile: env("BASALT_CELL_PROFILE", "local"), Domain: env("BASALT_DOMAIN", "db.example.com"),
			Sandbox: env("BASALT_CELL_SANDBOX", "gvisor"),
		},
		CellToken: os.Getenv("BASALT_CELL_AGENT_TOKEN"),
		CellCapacity: []store.CellCapacity{{
			Pool:        "shared",
			MilliCPU:    envInt("BASALT_CELL_SHARED_MILLICPU", 6000),
			MemoryBytes: envInt("BASALT_CELL_SHARED_MEMORY", 12<<30),
			Pods:        int(envInt("BASALT_CELL_SHARED_PODS", 30)),
		}, {
			// dedicated capacity is counted in whole nodes (Pods = nodes)
			Pool: "dedicated", MilliCPU: 0, MemoryBytes: 0,
			Pods: int(envInt("BASALT_CELL_DEDICATED_NODES", 3)),
		}},
		MaxClusters: int(envInt("BASALT_CELL_MAX_CLUSTERS", 50)),
	}
	if u := os.Getenv("BASALT_BACKUP_URL"); u != "" {
		// BASALT_BACKUP_URL is where the servers reach the store: http(s)://host:port/bucket/
		pu, err := url.Parse(u)
		if err != nil || pu.Host == "" || strings.Trim(pu.Path, "/") == "" {
			return c, fmt.Errorf("BASALT_BACKUP_URL must look like http://host:port/bucket/")
		}
		port, _ := strconv.Atoi(pu.Port())
		if port == 0 {
			port = 443
			if pu.Scheme == "http" {
				port = 80
			}
		}
		t := &model.BackupTarget{
			URL: strings.TrimSuffix(u, "/") + "/", Bucket: strings.Trim(pu.Path, "/"), Host: pu.Hostname(), Port: port,
			ControlPlaneEndpoint: env("BASALT_BACKUP_CONTROL_ENDPOINT", pu.Host), Secure: pu.Scheme == "https",
			EgressNamespace: os.Getenv("BASALT_BACKUP_EGRESS_NAMESPACE"),
		}
		if sel := os.Getenv("BASALT_BACKUP_EGRESS_POD_LABELS"); sel != "" {
			t.EgressPodSelector = map[string]string{}
			for _, kv := range strings.Split(sel, ",") {
				k, v, _ := strings.Cut(kv, "=")
				t.EgressPodSelector[k] = v
			}
		}
		if cidrs := os.Getenv("BASALT_BACKUP_EGRESS_CIDRS"); cidrs != "" {
			t.EgressCIDRs = strings.Split(cidrs, ",")
		}
		c.Cell.Backup = t
	}
	// ADR-0009 storage backends
	c.Cell.Storage = model.CellStorage{SSDClass: os.Getenv("BASALT_SSD_STORAGE_CLASS"), NVMeClass: os.Getenv("BASALT_NVME_STORAGE_CLASS")}
	provisioner := env("BASALT_OBJECT_PROVISIONER", "garage")
	ep := os.Getenv("BASALT_OBJECT_ENDPOINT")
	if ep == "" && provisioner == "aws" && os.Getenv("BASALT_OBJECT_REGION") != "" {
		ep = "https://s3." + os.Getenv("BASALT_OBJECT_REGION") + ".amazonaws.com"
	}
	if ep != "" {
		pu, err := url.Parse(ep)
		if err != nil || pu.Host == "" {
			return c, fmt.Errorf("BASALT_OBJECT_ENDPOINT must look like http://host:port or https://<account>.blob.core.windows.net")
		}
		port, _ := strconv.Atoi(pu.Port())
		if port == 0 {
			port = 443
			if pu.Scheme == "http" {
				port = 80
			}
		}
		o := &model.ObjectStoreTarget{
			Kind: env("BASALT_OBJECT_KIND", model.ObjectS3), Endpoint: strings.TrimSuffix(ep, "/"), Host: pu.Hostname(), Port: port,
			Region: os.Getenv("BASALT_OBJECT_REGION"), EgressNamespace: os.Getenv("BASALT_OBJECT_EGRESS_NAMESPACE"),
			BucketPrefix: os.Getenv("BASALT_OBJECT_BUCKET_PREFIX"),
		}
		if err := validBucketPrefix(o.BucketPrefix); err != nil {
			return c, err
		}
		switch env("BASALT_OBJECT_ADDRESSING", map[bool]string{true: "virtual", false: "path"}[provisioner == "aws"]) {
		case "virtual":
			o.VirtualHosted = true
		case "path":
		default:
			return c, fmt.Errorf("BASALT_OBJECT_ADDRESSING must be virtual or path")
		}
		if sel := os.Getenv("BASALT_OBJECT_EGRESS_POD_LABELS"); sel != "" {
			o.EgressPodSelector = map[string]string{}
			for _, kv := range strings.Split(sel, ",") {
				k, v, _ := strings.Cut(kv, "=")
				o.EgressPodSelector[k] = v
			}
		}
		if cidrs := os.Getenv("BASALT_OBJECT_EGRESS_CIDRS"); cidrs != "" {
			o.EgressCIDRs = strings.Split(cidrs, ",")
		}
		if provisioner == "aws" {
			if o.Region == "" {
				return c, fmt.Errorf("BASALT_OBJECT_REGION is required for the aws provisioner")
			}
			// server pods reach S3 by address: without CIDRs the NetworkPolicy lets them reach nothing
			if len(o.EgressCIDRs) == 0 {
				return c, fmt.Errorf("BASALT_OBJECT_EGRESS_CIDRS is required for the aws provisioner: the S3 ranges of the region (ip-ranges.json, service S3) or of the VPC endpoint")
			}
		}
		c.Cell.Storage.Object = o
		c.ObjectStore = ObjectStoreConfig{
			Provisioner: provisioner, AdminEndpoint: os.Getenv("BASALT_OBJECT_ADMIN_ENDPOINT"),
			ControlEndpoint: os.Getenv("BASALT_OBJECT_CONTROL_ENDPOINT"), AzureStorageAccountID: os.Getenv("BASALT_OBJECT_AZURE_ACCOUNT_ID"),
			AWSIAMPath: env("BASALT_OBJECT_AWS_IAM_PATH", "/basalt/"), AWSPermissionsBoundary: os.Getenv("BASALT_OBJECT_AWS_PERMISSIONS_BOUNDARY"),
			AWSAPIEndpoint:      os.Getenv("BASALT_OBJECT_AWS_API_ENDPOINT"),
			KeyRotationInterval: envDuration("BASALT_OBJECT_KEY_ROTATION_INTERVAL", 30*24*time.Hour),
		}
		if c.ObjectStore.KeyRotationInterval < 0 || (c.ObjectStore.KeyRotationInterval > 0 && c.ObjectStore.KeyRotationInterval < time.Hour) {
			return c, fmt.Errorf("BASALT_OBJECT_KEY_ROTATION_INTERVAL must be 0 (off) or at least 1h")
		}
		if p := c.ObjectStore.AWSIAMPath; !strings.HasPrefix(p, "/") || !strings.HasSuffix(p, "/") {
			return c, fmt.Errorf("BASALT_OBJECT_AWS_IAM_PATH must start and end with /")
		}
	}
	c.Backup = BackupConfig{
		STSEndpoint: os.Getenv("BASALT_BACKUP_STS_ENDPOINT"), STSRoleARN: os.Getenv("BASALT_BACKUP_STS_ROLE_ARN"), STSRegion: env("BASALT_BACKUP_STS_REGION", "us-east-1"),
		AccessKey: os.Getenv("BASALT_BACKUP_ACCESS_KEY"), SecretKey: os.Getenv("BASALT_BACKUP_SECRET_KEY"),
		Interval: envDuration("BASALT_BACKUP_INTERVAL", 24*time.Hour), FullEvery: int(envInt("BASALT_BACKUP_FULL_EVERY", 7)),
		Retention: envDuration("BASALT_BACKUP_RETENTION", 14*24*time.Hour), VerifyInterval: envDuration("BASALT_VERIFY_INTERVAL", 24*time.Hour),
		VerifySize: env("BASALT_VERIFY_SIZE", "dev-1"),
	}
	for _, pair := range strings.Split(os.Getenv("BASALT_API_TOKENS"), ",") {
		if pair == "" {
			continue
		}
		project, tok, ok := strings.Cut(pair, ":")
		if !ok || project == "" || len(tok) < 16 {
			return c, fmt.Errorf("BASALT_API_TOKENS entries are project:token with tokens of 16+ chars")
		}
		c.Tokens[tok] = project
	}
	return c, nil
}

func (c Config) CellTokenSHA256() string {
	s := sha256.Sum256([]byte(c.CellToken))
	return hex.EncodeToString(s[:])
}

var bucketPrefixRE = regexp.MustCompile(`^[a-z0-9][a-z0-9-]*$`)

// validBucketPrefix keeps <prefix><cluster id> a valid S3 bucket and Azure container name: lowercase
// letters, digits and single hyphens, 63 characters at most (cluster ids have 12), none of S3's
// reserved prefixes.
func validBucketPrefix(p string) error {
	if p == "" {
		return nil
	}
	if !bucketPrefixRE.MatchString(p) || strings.Contains(p, "--") || len(p)+12 > 63 {
		return fmt.Errorf("BASALT_OBJECT_BUCKET_PREFIX must be lowercase letters, digits and single hyphens, at most 51 characters")
	}
	for _, reserved := range []string{"xn--", "sthree-", "amzn-s3-demo-"} {
		if strings.HasPrefix(p, reserved) {
			return fmt.Errorf("BASALT_OBJECT_BUCKET_PREFIX may not start with %q (reserved by S3)", reserved)
		}
	}
	return nil
}
