// objstore-check inspects object-storage clusters' buckets from the operator side (ADR-0009):
// for each cluster it lists the objects in basalt-<id> with that cluster's own key, grouped by the
// first path segment (one prefix per replica), then tries every other given cluster's bucket and
// the backup bucket with the same key, which must be refused.
// Usage: objstore-check <clusterID>...   (env: the control plane's, BASALT_OBJECT_CONTROL_ENDPOINT)
package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/avilashs/clickhouse_as_service/internal/config"
	"github.com/avilashs/clickhouse_as_service/internal/model"
	"github.com/avilashs/clickhouse_as_service/internal/secrets"
)

func main() {
	ctx := context.Background()
	cfg, err := config.Load()
	check(err)
	st, err := secrets.NewFileStore(cfg.SecretsDir)
	check(err)
	endpoint := os.Getenv("BASALT_OBJECT_CONTROL_ENDPOINT")
	ids := os.Args[1:]
	failed := false
	for _, id := range ids {
		// the newest generation of the cluster's credentials (each rotation adds one)
		var ak, sk string
		for gen := int64(0); gen < 1000; gen++ {
			n := model.ObjectSecrets(id, gen)
			a, aerr := st.Get(ctx, n.AccessKey)
			s, serr := st.Get(ctx, n.SecretKey)
			if aerr == nil && serr == nil {
				ak, sk = a, s
				fmt.Printf("%s: credentials generation %d (%s)\n", id, gen, ak)
			}
		}
		if ak == "" {
			check(fmt.Errorf("no stored credentials for %s", id))
		}
		c, err := minio.New(endpoint, &minio.Options{Creds: credentials.NewStaticV4(ak, sk, ""), Region: "us-east-1"})
		check(err)
		prefixes := map[string][2]int64{}
		for o := range c.ListObjects(ctx, cfg.Cell.Storage.Object.Bucket(id), minio.ListObjectsOptions{Recursive: true}) {
			check(o.Err)
			p := strings.SplitN(o.Key, "/", 2)[0]
			v := prefixes[p]
			prefixes[p] = [2]int64{v[0] + 1, v[1] + o.Size}
		}
		keys := make([]string, 0, len(prefixes))
		for p := range prefixes {
			keys = append(keys, p)
		}
		sort.Strings(keys)
		fmt.Printf("%s: bucket %s\n", id, cfg.Cell.Storage.Object.Bucket(id))
		for _, p := range keys {
			fmt.Printf("  %-40s %6d objects %10d bytes\n", p+"/", prefixes[p][0], prefixes[p][1])
		}
		others := []string{"basalt-backups"}
		for _, o := range ids {
			if o != id {
				others = append(others, cfg.Cell.Storage.Object.Bucket(o))
			}
		}
		for _, b := range others {
			var lerr error
			for o := range c.ListObjects(ctx, b, minio.ListObjectsOptions{MaxKeys: 1}) {
				lerr = o.Err
				break
			}
			_, perr := c.PutObject(ctx, b, "basalt-probe", strings.NewReader("x"), 1, minio.PutObjectOptions{})
			fmt.Printf("  key of %s on bucket %s: list=%s put=%s\n", id, b, verdict(lerr), verdict(perr))
			if lerr == nil || perr == nil {
				failed = true
			}
		}
	}
	if failed {
		fmt.Println("FAIL: a cluster's key reached a bucket that is not its own")
		os.Exit(1)
	}
}

func verdict(err error) string {
	if err == nil {
		return "ALLOWED"
	}
	r := minio.ToErrorResponse(err)
	if r.Code == "" {
		return "refused (" + err.Error() + ")"
	}
	return "refused (" + r.Code + ")"
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "objstore-check:", err)
		os.Exit(1)
	}
}
