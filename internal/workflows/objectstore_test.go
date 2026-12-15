package workflows

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"go.temporal.io/sdk/temporal"

	"github.com/avilashs/clickhouse_as_service/internal/model"
	"github.com/avilashs/clickhouse_as_service/internal/objectstore"
	"github.com/avilashs/clickhouse_as_service/internal/secrets"
)

// countingProvisioner hands out a new key on every Ensure, as AWS does.
type countingProvisioner struct {
	calls int
	err   error
}

func (p *countingProvisioner) Ensure(context.Context, string) (objectstore.Credentials, error) {
	if p.err != nil {
		return objectstore.Credentials{}, p.err
	}
	p.calls++
	return objectstore.Credentials{AccessKey: fmt.Sprintf("AK%d", p.calls), SecretKey: fmt.Sprintf("SK%d", p.calls)}, nil
}
func (p *countingProvisioner) Delete(context.Context, string) error { return nil }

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
	ak, _ := sec.Get(ctx, model.ObjectAccessKeySecret("c1"))
	sk, _ := sec.Get(ctx, model.ObjectSecretKeySecret("c1"))
	if ak != "AK1" || sk != "SK1" {
		t.Errorf("stored %s/%s", ak, sk)
	}
}

// A crash between the two writes leaves half a key pair: it is cleared and a whole new pair stored,
// never the old access key with a new secret.
func TestObjectCredentialsPartialSetReplaced(t *testing.T) {
	ctx := context.Background()
	sec, _ := secrets.NewFileStore(t.TempDir())
	if _, err := sec.GetOrCreate(ctx, model.ObjectAccessKeySecret("c1"), func() (string, error) { return "AK-stale", nil }); err != nil {
		t.Fatal(err)
	}
	p := &countingProvisioner{}
	if err := provisionObjectCredentials(ctx, sec, p, "c1"); err != nil {
		t.Fatal(err)
	}
	ak, _ := sec.Get(ctx, model.ObjectAccessKeySecret("c1"))
	sk, _ := sec.Get(ctx, model.ObjectSecretKeySecret("c1"))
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
