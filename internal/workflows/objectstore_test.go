package workflows

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.temporal.io/sdk/temporal"

	"github.com/avilashs/clickhouse_as_service/internal/model"
	"github.com/avilashs/clickhouse_as_service/internal/objectstore"
	"github.com/avilashs/clickhouse_as_service/internal/secrets"
)

// countingProvisioner hands out a new key on every Ensure, as AWS does.
type countingProvisioner struct {
	calls   int
	err     error
	revoked []string
}

func (p *countingProvisioner) Ensure(context.Context, string) (objectstore.Credentials, error) {
	if p.err != nil {
		return objectstore.Credentials{}, p.err
	}
	p.calls++
	return objectstore.Credentials{AccessKey: fmt.Sprintf("AK%d", p.calls), SecretKey: fmt.Sprintf("SK%d", p.calls)}, nil
}
func (p *countingProvisioner) Delete(context.Context, string) error { return nil }
func (p *countingProvisioner) Rotate(ctx context.Context, id string, _ objectstore.Credentials) (objectstore.Credentials, error) {
	return p.Ensure(ctx, id)
}
func (p *countingProvisioner) Revoke(_ context.Context, _ string, old objectstore.Credentials) error {
	p.revoked = append(p.revoked, old.AccessKey)
	return nil
}

func TestObjectCredentialsProvisionedOnce(t *testing.T) {
	ctx := context.Background()
	sec, err := secrets.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	p := &countingProvisioner{}
	for i := 0; i < 3; i++ { // retried activity
		if err := provisionObjectCredentials(ctx, sec, p, "c1"); err != nil {
			t.Fatal(err)
		}
	}
	if p.calls != 1 {
		t.Errorf("provisioned %d times; a stored key must not be replaced", p.calls)
	}
	ak, _ := sec.Get(ctx, model.ObjectSecrets("c1", 0).AccessKey)
	sk, _ := sec.Get(ctx, model.ObjectSecrets("c1", 0).SecretKey)
	if ak != "AK1" || sk != "SK1" {
		t.Errorf("stored %s/%s", ak, sk)
	}
}

// A crash between the two writes leaves half a key pair: it is cleared and a whole new pair stored,
// never the old access key with a new secret.
func TestObjectCredentialsPartialSetReplaced(t *testing.T) {
	ctx := context.Background()
	sec, _ := secrets.NewFileStore(t.TempDir())
	if _, err := sec.GetOrCreate(ctx, model.ObjectSecrets("c1", 0).AccessKey, func() (string, error) { return "AK-stale", nil }); err != nil {
		t.Fatal(err)
	}
	p := &countingProvisioner{}
	if err := provisionObjectCredentials(ctx, sec, p, "c1"); err != nil {
		t.Fatal(err)
	}
	ak, _ := sec.Get(ctx, model.ObjectSecrets("c1", 0).AccessKey)
	sk, _ := sec.Get(ctx, model.ObjectSecrets("c1", 0).SecretKey)
	if ak != "AK1" || sk != "SK1" {
		t.Errorf("stored %s/%s, want the pair from one Ensure", ak, sk)
	}
}

func TestObjectCredentialsPermanentErrorStopsRetries(t *testing.T) {
	sec, _ := secrets.NewFileStore(t.TempDir())
	err := provisionObjectCredentials(context.Background(), sec, &countingProvisioner{err: objectstore.Permanent(errors.New("name taken"))}, "c1")
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || !ae.NonRetryable() {
		t.Fatalf("want a non-retryable error, got %v", err)
	}
	err = provisionObjectCredentials(context.Background(), sec, &countingProvisioner{err: errors.New("throttled")}, "c1")
	if errors.As(err, &ae) {
		t.Fatalf("a transient error must stay retryable: %v", err)
	}
}

func TestRotationKeepsTheCurrentGenerationUntilRevoked(t *testing.T) {
	ctx := context.Background()
	sec, _ := secrets.NewFileStore(t.TempDir())
	p := &countingProvisioner{}
	if err := provisionObjectCredentials(ctx, sec, p, "c1"); err != nil {
		t.Fatal(err)
	}
	// rotation 0 -> 1, retried: one new key, stored beside the old one
	for i := 0; i < 3; i++ {
		if err := issueNextCredentials(ctx, sec, p, "c1", 0); err != nil {
			t.Fatal(err)
		}
	}
	if p.calls != 2 {
		t.Fatalf("provider called %d times, want 2 (create, one rotation)", p.calls)
	}
	g0, _ := readCredentials(ctx, sec, model.ObjectSecrets("c1", 0))
	g1, _ := readCredentials(ctx, sec, model.ObjectSecrets("c1", 1))
	if g0.AccessKey != "AK1" || g1.AccessKey != "AK2" || g1.SecretKey != "SK2" {
		t.Fatalf("generations %+v %+v", g0, g1)
	}
	// revoking generation 0 ends AK1 and forgets it, and leaves generation 1 (stored below
	// generation 0's directory) alone
	if err := revokeCredentials(ctx, sec, p, "c1", 0); err != nil {
		t.Fatal(err)
	}
	if len(p.revoked) != 1 || p.revoked[0] != "AK1" {
		t.Errorf("revoked %v", p.revoked)
	}
	if credentialsStored(ctx, sec, model.ObjectSecrets("c1", 0)) {
		t.Error("generation 0 still stored")
	}
	if g, err := readCredentials(ctx, sec, model.ObjectSecrets("c1", 1)); err != nil || g.AccessKey != "AK2" {
		t.Errorf("generation 1 damaged: %+v %v", g, err)
	}
	// revoking again is a no-op at the provider
	if err := revokeCredentials(ctx, sec, p, "c1", 0); err != nil || len(p.revoked) != 1 {
		t.Errorf("second revoke: %v %v", err, p.revoked)
	}
	// the next rotation builds on generation 1
	if err := issueNextCredentials(ctx, sec, p, "c1", 1); err != nil {
		t.Fatal(err)
	}
	if g, _ := readCredentials(ctx, sec, model.ObjectSecrets("c1", 2)); g.AccessKey != "AK3" {
		t.Errorf("generation 2 %+v", g)
	}
}

func TestRotationNeedsTheCurrentCredentials(t *testing.T) {
	sec, _ := secrets.NewFileStore(t.TempDir())
	err := issueNextCredentials(context.Background(), sec, &countingProvisioner{}, "c1", 0)
	var ae *temporal.ApplicationError
	if !errors.As(err, &ae) || !ae.NonRetryable() {
		t.Fatalf("rotating without current credentials must fail for good: %v", err)
	}
}

func TestRotationDue(t *testing.T) {
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	old, recent := now.Add(-31*24*time.Hour), now.Add(-time.Hour)
	obj := func(created time.Time, rotated *time.Time, state model.ClusterState) model.Cluster {
		return model.Cluster{ID: "c", ProjectID: "p", State: state, CreatedAt: created, ObjectKeyRotatedAt: rotated,
			Spec: model.ClusterSpec{Storage: model.StorageObject}}
	}
	month := 30 * 24 * time.Hour
	for name, tc := range map[string]struct {
		c    model.Cluster
		want bool
	}{
		"created a month ago": {obj(old, nil, model.ClusterActive), true},
		"created an hour ago": {obj(recent, nil, model.ClusterActive), false},
		"rotated an hour ago": {obj(old, &recent, model.ClusterActive), false},
		"rotated a month ago": {obj(old, &old, model.ClusterActive), true},
		"updating":            {obj(old, nil, model.ClusterUpdating), false},
		"ssd cluster":         {model.Cluster{State: model.ClusterActive, CreatedAt: old}, false},
		"scratch verification one": {func() model.Cluster {
			c := obj(old, nil, model.ClusterActive)
			c.ProjectID = model.ScratchProject
			return c
		}(), false},
	} {
		if got := rotationDue(tc.c, month, now); got != tc.want {
			t.Errorf("%s: due=%v, want %v", name, got, tc.want)
		}
	}
	if rotationDue(obj(old, nil, model.ClusterActive), 0, now) {
		t.Error("interval 0 means never")
	}
}
