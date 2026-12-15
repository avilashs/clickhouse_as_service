// Package objectstore provisions what an object-storage cluster needs (ADR-0009): its own bucket
// (S3) or container (Azure) and credentials that reach that bucket only, and removes both when the
// cluster is deleted. The servers use the store directly; the control plane never moves table data.
package objectstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/avilashs/clickhouse_as_service/internal/model"
)

// Credentials reach one cluster's bucket. S3 stores use the key pair; Azure uses ConnectionString
// (blob endpoint and a container SAS).
type Credentials struct {
	AccessKey, SecretKey string
	ConnectionString     string
}

// Provisioner creates and removes a cluster's bucket and credentials. Both calls are idempotent:
// a retried workflow activity finds what it made before.
type Provisioner interface {
	Ensure(ctx context.Context, clusterID string) (Credentials, error)
	// Delete removes every object, the bucket and the credentials. A cluster with none is no error.
	Delete(ctx context.Context, clusterID string) error
	// Rotate issues new credentials for the cluster's bucket while current keeps working. It first
	// removes any other credentials the bucket has (left by a rotation that never finished), so a
	// retry never piles up keys. Revoke ends old credentials once nothing uses them.
	Rotate(ctx context.Context, clusterID string, current Credentials) (Credentials, error)
	Revoke(ctx context.Context, clusterID string, old Credentials) error
}

// GarageAdminTokenSecret is the secret-store name of the Garage admin token (local fixture).
const GarageAdminTokenSecret = "objectstore/garage-admin-token"

func keyName(clusterID string) string { return "basalt-" + clusterID }

// BucketName is a cluster's bucket (or container) for a bucket prefix ("" = the default).
func BucketName(prefix, clusterID string) string { return model.ObjectBucketName(prefix, clusterID) }

// Permanent marks an error that retrying cannot fix (a bucket name taken by another account, a
// user the platform did not create); the workflow fails at once instead of retrying.
func Permanent(err error) error { return permanentError{err} }

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

type permanentError struct{ error }

func (p permanentError) Unwrap() error { return p.error }

// ---------------------------------------------------------------- Garage (S3, local fixture)

// Garage provisions buckets and keys through Garage's admin API (v2). Each cluster gets a bucket and
// a key allowed to read and write that bucket only.
type Garage struct {
	AdminEndpoint string // e.g. http://127.0.0.1:23903
	AdminToken    string
	BucketPrefix  string // see BucketName
	// S3Endpoint (host:port) and S3Secure are the control plane's view of the S3 API, used to empty a
	// bucket before deleting it.
	S3Endpoint string
	S3Secure   bool
	HTTP       *http.Client
}

func (g Garage) call(ctx context.Context, method, path string, body, out any) (int, error) {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(g.AdminEndpoint, "/")+path, rd)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+g.AdminToken)
	req.Header.Set("Content-Type", "application/json")
	hc := g.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return resp.StatusCode, fmt.Errorf("garage %s %s: %d %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 {
		return resp.StatusCode, json.Unmarshal(raw, out)
	}
	return resp.StatusCode, nil
}

type garageBucket struct {
	ID   string `json:"id"`
	Keys []struct {
		AccessKeyID string `json:"accessKeyId"`
	} `json:"keys"`
}

type garageKey struct {
	AccessKeyID     string `json:"accessKeyId"`
	SecretAccessKey string `json:"secretAccessKey"`
}

func (g Garage) bucket(ctx context.Context, clusterID string) (garageBucket, bool, error) {
	var b garageBucket
	st, err := g.call(ctx, http.MethodGet, "/v2/GetBucketInfo?globalAlias="+url.QueryEscape(BucketName(g.BucketPrefix, clusterID)), nil, &b)
	if st == http.StatusNotFound || st == http.StatusBadRequest {
		return b, false, nil
	}
	return b, err == nil, err
}

func (g Garage) key(ctx context.Context, clusterID string) (garageKey, bool, error) {
	var k garageKey
	st, err := g.call(ctx, http.MethodGet, "/v2/GetKeyInfo?showSecretKey=true&search="+url.QueryEscape(keyName(clusterID)), nil, &k)
	if st == http.StatusNotFound || st == http.StatusBadRequest {
		return k, false, nil
	}
	return k, err == nil, err
}

func (g Garage) Ensure(ctx context.Context, clusterID string) (Credentials, error) {
	b, ok, err := g.bucket(ctx, clusterID)
	if err != nil {
		return Credentials{}, err
	}
	if !ok {
		if _, err := g.call(ctx, http.MethodPost, "/v2/CreateBucket", map[string]any{"globalAlias": BucketName(g.BucketPrefix, clusterID)}, &b); err != nil {
			return Credentials{}, err
		}
	}
	k, ok, err := g.key(ctx, clusterID)
	if err != nil {
		return Credentials{}, err
	}
	if !ok {
		if _, err := g.call(ctx, http.MethodPost, "/v2/CreateKey", map[string]any{"name": keyName(clusterID)}, &k); err != nil {
			return Credentials{}, err
		}
	}
	if k.SecretAccessKey == "" { // CreateKey returns it; GetKeyInfo only with showSecretKey
		if k, _, err = g.key(ctx, clusterID); err != nil {
			return Credentials{}, err
		}
	}
	if _, err := g.call(ctx, http.MethodPost, "/v2/AllowBucketKey", map[string]any{
		"bucketId": b.ID, "accessKeyId": k.AccessKeyID,
		"permissions": map[string]bool{"read": true, "write": true, "owner": false},
	}, nil); err != nil {
		return Credentials{}, err
	}
	if k.AccessKeyID == "" || k.SecretAccessKey == "" {
		return Credentials{}, fmt.Errorf("garage returned no key for cluster %s", clusterID)
	}
	return Credentials{AccessKey: k.AccessKeyID, SecretKey: k.SecretAccessKey}, nil
}

func (g Garage) Delete(ctx context.Context, clusterID string) error {
	b, bucketOK, err := g.bucket(ctx, clusterID)
	if err != nil {
		return err
	}
	// every key the bucket grants: the cluster's current one, and any left by an unfinished rotation
	keys := map[string]bool{}
	for _, k := range b.Keys {
		keys[k.AccessKeyID] = true
	}
	if k, ok, err := g.key(ctx, clusterID); err != nil {
		return err
	} else if ok {
		keys[k.AccessKeyID] = true // created, but its bucket grant may not have been
	}
	if bucketOK {
		var k garageKey
		for id := range keys {
			if _, err := g.call(ctx, http.MethodGet, "/v2/GetKeyInfo?showSecretKey=true&id="+url.QueryEscape(id), nil, &k); err == nil && k.SecretAccessKey != "" {
				break
			}
		}
		if k.SecretAccessKey == "" {
			return fmt.Errorf("bucket %s exists without a key that can empty it; empty it by hand", BucketName(g.BucketPrefix, clusterID))
		}
		if err := EmptyBucket(ctx, g.S3Endpoint, g.S3Secure, k.AccessKeyID, k.SecretAccessKey, BucketName(g.BucketPrefix, clusterID)); err != nil {
			return err
		}
		if _, err := g.call(ctx, http.MethodPost, "/v2/DeleteBucket?id="+url.QueryEscape(b.ID), nil, nil); err != nil {
			return err
		}
	}
	for id := range keys {
		if err := g.deleteKey(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (g Garage) deleteKey(ctx context.Context, id string) error {
	st, err := g.call(ctx, http.MethodPost, "/v2/DeleteKey?id="+url.QueryEscape(id), nil, nil)
	if st == http.StatusNotFound || st == http.StatusBadRequest {
		return nil // already gone
	}
	return err
}

// Rotate creates a second key on the bucket. Rotated keys are named basalt-<cluster>-r<time>.
func (g Garage) Rotate(ctx context.Context, clusterID string, current Credentials) (Credentials, error) {
	b, ok, err := g.bucket(ctx, clusterID)
	if err != nil {
		return Credentials{}, err
	}
	if !ok {
		return Credentials{}, Permanent(fmt.Errorf("cluster %s has no bucket to rotate credentials for", clusterID))
	}
	for _, k := range b.Keys {
		if k.AccessKeyID != current.AccessKey {
			if err := g.deleteKey(ctx, k.AccessKeyID); err != nil {
				return Credentials{}, err
			}
		}
	}
	var k garageKey
	name := fmt.Sprintf("%s-r%d", keyName(clusterID), time.Now().UnixNano())
	if _, err := g.call(ctx, http.MethodPost, "/v2/CreateKey", map[string]any{"name": name}, &k); err != nil {
		return Credentials{}, err
	}
	if _, err := g.call(ctx, http.MethodPost, "/v2/AllowBucketKey", map[string]any{
		"bucketId": b.ID, "accessKeyId": k.AccessKeyID,
		"permissions": map[string]bool{"read": true, "write": true, "owner": false},
	}, nil); err != nil {
		return Credentials{}, err
	}
	if k.AccessKeyID == "" || k.SecretAccessKey == "" {
		return Credentials{}, fmt.Errorf("garage returned no key for cluster %s", clusterID)
	}
	return Credentials{AccessKey: k.AccessKeyID, SecretKey: k.SecretAccessKey}, nil
}

func (g Garage) Revoke(ctx context.Context, _ string, old Credentials) error {
	if old.AccessKey == "" {
		return nil
	}
	return g.deleteKey(ctx, old.AccessKey)
}

// EmptyBucket removes every object of a bucket and checks that none is left.
func EmptyBucket(ctx context.Context, endpoint string, secure bool, accessKey, secretKey, bucket string) error {
	c, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4(accessKey, secretKey, ""), Secure: secure, Region: "us-east-1"})
	if err != nil {
		return err
	}
	keys := make(chan minio.ObjectInfo)
	listErr := make(chan error, 1)
	go func() {
		defer close(keys)
		for obj := range c.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true}) {
			if obj.Err != nil {
				listErr <- obj.Err
				return
			}
			keys <- obj
		}
	}()
	for e := range c.RemoveObjects(ctx, bucket, keys, minio.RemoveObjectsOptions{}) {
		if e.Err != nil {
			return e.Err
		}
	}
	select {
	case err := <-listErr:
		return err
	default:
	}
	for obj := range c.ListObjects(ctx, bucket, minio.ListObjectsOptions{Recursive: true, MaxKeys: 1}) {
		if obj.Err != nil {
			return obj.Err
		}
		return fmt.Errorf("objects remain in %s", bucket)
	}
	return nil
}

// ---------------------------------------------------------------- Azure Blob (ARM)

// Azure provisions one container per cluster in the cell's storage account through Azure Resource
// Manager, and hands the servers a service SAS for that container only. Deleting the container
// removes its blobs and makes the SAS useless.
type Azure struct {
	StorageAccountID string        // /subscriptions/…/resourceGroups/…/providers/Microsoft.Storage/storageAccounts/<name>
	BucketPrefix     string        // container names: see BucketName
	ARM              string        // default https://management.azure.com
	Token            func() string // bearer token for ARM; nil when a proxy or the environment adds it
	SASLifetime      time.Duration // default one year; rotation is not built yet (ADR-0009)
	HTTP             *http.Client
	Now              func() time.Time
}

const armAPI = "2023-05-01"

func (a Azure) account() string {
	parts := strings.Split(strings.TrimSuffix(a.StorageAccountID, "/"), "/")
	return parts[len(parts)-1]
}

func (a Azure) call(ctx context.Context, method, path string, body, out any) (int, error) {
	base := a.ARM
	if base == "" {
		base = "https://management.azure.com"
	}
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+a.StorageAccountID+path, rd)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	if a.Token != nil {
		req.Header.Set("Authorization", "Bearer "+a.Token())
	}
	hc := a.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 60 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 && resp.StatusCode != http.StatusNotFound {
		return resp.StatusCode, fmt.Errorf("azure %s %s: %d %s", method, path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out != nil && len(raw) > 0 && resp.StatusCode < 300 {
		return resp.StatusCode, json.Unmarshal(raw, out)
	}
	return resp.StatusCode, nil
}

func (a Azure) Ensure(ctx context.Context, clusterID string) (Credentials, error) {
	container := BucketName(a.BucketPrefix, clusterID)
	if _, err := a.call(ctx, http.MethodPut, "/blobServices/default/containers/"+container+"?api-version="+armAPI,
		map[string]any{"properties": map[string]any{"publicAccess": "None"}}, nil); err != nil {
		return Credentials{}, err
	}
	return a.sas(ctx, container)
}

// Rotate issues a new SAS for the container.
func (a Azure) Rotate(ctx context.Context, clusterID string, _ Credentials) (Credentials, error) {
	return a.sas(ctx, BucketName(a.BucketPrefix, clusterID))
}

// Revoke cannot end a service SAS: one that is not tied to a stored access policy stays valid
// until it expires, unless the account key that signed it is rotated, which would end every
// cluster's SAS. SASLifetime therefore bounds how long a replaced SAS keeps working; set it to a
// small multiple of the rotation interval (ADR-0009).
func (a Azure) Revoke(context.Context, string, Credentials) error { return nil }

func (a Azure) sas(ctx context.Context, container string) (Credentials, error) {
	now := time.Now
	if a.Now != nil {
		now = a.Now
	}
	life := a.SASLifetime
	if life == 0 {
		life = 365 * 24 * time.Hour
	}
	var sas struct {
		Token string `json:"serviceSasToken"`
	}
	if _, err := a.call(ctx, http.MethodPost, "/ListServiceSas?api-version="+armAPI, map[string]any{
		"canonicalizedResource": "/blob/" + a.account() + "/" + container,
		"signedResource":        "c",
		"signedPermission":      "racwdl", // read, add, create, write, delete, list: what the blob disk needs
		"signedProtocol":        "https",
		"signedExpiry":          now().Add(life).UTC().Format(time.RFC3339),
	}, &sas); err != nil {
		return Credentials{}, err
	}
	if sas.Token == "" {
		return Credentials{}, fmt.Errorf("azure returned no SAS for container %s", container)
	}
	return Credentials{ConnectionString: fmt.Sprintf("BlobEndpoint=https://%s.blob.core.windows.net/;SharedAccessSignature=%s", a.account(), sas.Token)}, nil
}

func (a Azure) Delete(ctx context.Context, clusterID string) error {
	_, err := a.call(ctx, http.MethodDelete, "/blobServices/default/containers/"+BucketName(a.BucketPrefix, clusterID)+"?api-version="+armAPI, nil, nil)
	return err
}
