package objectstore

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeGarage implements the admin API calls the provisioner uses, with the same answers for
// "not found" that Garage gives (404).
type fakeGarage struct {
	mu      sync.Mutex
	buckets map[string]string            // alias -> id
	keys    map[string][2]string         // name -> id, secret
	allowed map[string]map[string]string // bucket id -> key id -> perms
	calls   []string
}

func newFakeGarage() *fakeGarage {
	return &fakeGarage{buckets: map[string]string{}, keys: map[string][2]string{}, allowed: map[string]map[string]string{}}
}

func (f *fakeGarage) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if r.Header.Get("Authorization") != "Bearer admin-token" {
		w.WriteHeader(403)
		return
	}
	f.calls = append(f.calls, r.Method+" "+r.URL.Path)
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	q := r.URL.Query()
	switch r.URL.Path {
	case "/v2/GetBucketInfo":
		id, ok := f.buckets[q.Get("globalAlias")]
		if !ok {
			w.WriteHeader(404)
			return
		}
		keys := []map[string]string{}
		for k := range f.allowed[id] {
			keys = append(keys, map[string]string{"accessKeyId": k})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "keys": keys})
	case "/v2/CreateBucket":
		alias := body["globalAlias"].(string)
		f.buckets[alias] = "bid-" + alias
		_ = json.NewEncoder(w).Encode(map[string]string{"id": "bid-" + alias})
	case "/v2/GetKeyInfo":
		k, ok := f.keys[q.Get("search")]
		if q.Get("id") != "" {
			for _, kk := range f.keys {
				if kk[0] == q.Get("id") {
					k, ok = kk, true
				}
			}
		}
		if !ok {
			w.WriteHeader(404)
			return
		}
		out := map[string]string{"accessKeyId": k[0]}
		if q.Get("showSecretKey") == "true" {
			out["secretAccessKey"] = k[1]
		}
		_ = json.NewEncoder(w).Encode(out)
	case "/v2/CreateKey":
		name := body["name"].(string)
		f.keys[name] = [2]string{"GK" + name, "secret-" + name}
		_ = json.NewEncoder(w).Encode(map[string]string{"accessKeyId": "GK" + name, "secretAccessKey": "secret-" + name})
	case "/v2/AllowBucketKey":
		b, k := body["bucketId"].(string), body["accessKeyId"].(string)
		p, _ := json.Marshal(body["permissions"])
		if f.allowed[b] == nil {
			f.allowed[b] = map[string]string{}
		}
		f.allowed[b][k] = string(p)
		_ = json.NewEncoder(w).Encode(map[string]string{})
	case "/v2/DeleteBucket":
		for a, id := range f.buckets {
			if id == q.Get("id") {
				delete(f.buckets, a)
			}
		}
	case "/v2/DeleteKey":
		found := false
		for n, k := range f.keys {
			if k[0] == q.Get("id") {
				delete(f.keys, n)
				found = true
			}
		}
		for _, grants := range f.allowed {
			delete(grants, q.Get("id"))
		}
		if !found {
			w.WriteHeader(404)
		}
	default:
		w.WriteHeader(404)
	}
}

func TestGarageEnsureIsIdempotentAndScoped(t *testing.T) {
	f := newFakeGarage()
	srv := httptest.NewServer(f)
	defer srv.Close()
	g := Garage{AdminEndpoint: srv.URL, AdminToken: "admin-token"}
	ctx := context.Background()
	c1, err := g.Ensure(ctx, "cabc")
	if err != nil {
		t.Fatal(err)
	}
	c2, err := g.Ensure(ctx, "cabc") // a retried activity
	if err != nil {
		t.Fatal(err)
	}
	if c1 != c2 || c1.AccessKey != "GKbasalt-cabc" || c1.SecretKey != "secret-basalt-cabc" {
		t.Fatalf("credentials %+v then %+v", c1, c2)
	}
	if len(f.buckets) != 1 || len(f.keys) != 1 {
		t.Fatalf("retries created duplicates: %v %v", f.buckets, f.keys)
	}
	perms := f.allowed["bid-basalt-cabc"]["GKbasalt-cabc"]
	if perms != `{"owner":false,"read":true,"write":true}` {
		t.Fatalf("the key must read and write its own bucket and not own it: %s", perms)
	}
	if _, err := g.Ensure(ctx, "cother"); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.allowed["bid-basalt-cother"]["GKbasalt-cabc"]; ok {
		t.Fatal("one cluster's key was allowed on another cluster's bucket")
	}
}

func TestGarageDeleteOfAMissingClusterIsNoError(t *testing.T) {
	srv := httptest.NewServer(newFakeGarage())
	defer srv.Close()
	if err := (Garage{AdminEndpoint: srv.URL, AdminToken: "admin-token"}).Delete(context.Background(), "cnone"); err != nil {
		t.Fatal(err)
	}
}

func TestGarageRefusesWithoutTheAdminToken(t *testing.T) {
	srv := httptest.NewServer(newFakeGarage())
	defer srv.Close()
	if _, err := (Garage{AdminEndpoint: srv.URL, AdminToken: "wrong"}).Ensure(context.Background(), "cabc"); err == nil {
		t.Fatal("expected an error")
	}
}

func TestAzureEnsureCreatesAPrivateContainerAndAContainerSAS(t *testing.T) {
	var got []string
	var sasReq map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = append(got, r.Method+" "+r.URL.Path)
		switch {
		case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/blobServices/default/containers/basalt-cabc"):
			var b map[string]any
			_ = json.NewDecoder(r.Body).Decode(&b)
			if b["properties"].(map[string]any)["publicAccess"] != "None" {
				t.Errorf("container must be private: %v", b)
			}
			w.WriteHeader(201)
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/ListServiceSas"):
			_ = json.NewDecoder(r.Body).Decode(&sasReq)
			_ = json.NewEncoder(w).Encode(map[string]string{"serviceSasToken": "sv=x&sig=y"})
		case r.Method == http.MethodDelete:
			w.WriteHeader(200)
		default:
			w.WriteHeader(400)
		}
	}))
	defer srv.Close()
	id := "/subscriptions/s/resourceGroups/rg/providers/Microsoft.Storage/storageAccounts/acct1"
	a := Azure{StorageAccountID: id, ARM: srv.URL, Now: func() time.Time { return time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC) }}
	c, err := a.Ensure(context.Background(), "cabc")
	if err != nil {
		t.Fatal(err)
	}
	if c.ConnectionString != "BlobEndpoint=https://acct1.blob.core.windows.net/;SharedAccessSignature=sv=x&sig=y" {
		t.Fatalf("connection string %q", c.ConnectionString)
	}
	if sasReq["canonicalizedResource"] != "/blob/acct1/basalt-cabc" || sasReq["signedResource"] != "c" || sasReq["signedProtocol"] != "https" {
		t.Fatalf("the SAS must cover this container only, over https: %v", sasReq)
	}
	if sasReq["signedExpiry"] != "2027-12-14T00:00:00Z" {
		t.Fatalf("expiry %v", sasReq["signedExpiry"])
	}
	if err := a.Delete(context.Background(), "cabc"); err != nil {
		t.Fatal(err)
	}
	if got[len(got)-1] != "DELETE "+id+"/blobServices/default/containers/basalt-cabc" {
		t.Fatalf("calls %v", got)
	}
}

func TestGarageRotateAndRevoke(t *testing.T) {
	f := newFakeGarage()
	srv := httptest.NewServer(f)
	defer srv.Close()
	g := Garage{AdminEndpoint: srv.URL, AdminToken: "admin-token"}
	ctx := context.Background()
	old, err := g.Ensure(ctx, "cabc")
	if err != nil {
		t.Fatal(err)
	}
	first, err := g.Rotate(ctx, "cabc", old)
	if err != nil {
		t.Fatal(err)
	}
	// a retry whose first result was never stored: the unused key goes, the current one stays
	next, err := g.Rotate(ctx, "cabc", old)
	if err != nil {
		t.Fatal(err)
	}
	grants := f.allowed["bid-basalt-cabc"]
	if len(grants) != 2 || grants[old.AccessKey] == "" || grants[next.AccessKey] != `{"owner":false,"read":true,"write":true}` {
		t.Fatalf("grants after rotation: %v", grants)
	}
	if _, ok := grants[first.AccessKey]; ok || first.AccessKey == next.AccessKey {
		t.Fatalf("the unused key of the first attempt is still granted: %v", grants)
	}
	if err := g.Revoke(ctx, "cabc", old); err != nil {
		t.Fatal(err)
	}
	if err := g.Revoke(ctx, "cabc", old); err != nil {
		t.Fatalf("revoking twice: %v", err)
	}
	if len(grants) != 1 || grants[next.AccessKey] == "" {
		t.Fatalf("after revoke: %v", grants)
	}
	if _, err := g.Rotate(ctx, "cnone", Credentials{}); !IsPermanent(err) {
		t.Errorf("rotating a cluster without a bucket must fail for good: %v", err)
	}
}

func TestAzureRotateIssuesANewSAS(t *testing.T) {
	var issued int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/ListServiceSas") {
			issued++
			_ = json.NewEncoder(w).Encode(map[string]string{"serviceSasToken": fmt.Sprintf("sv=x&sig=%d", issued)})
		}
	}))
	defer srv.Close()
	az := Azure{StorageAccountID: "/subscriptions/s/resourceGroups/r/providers/Microsoft.Storage/storageAccounts/acct", ARM: srv.URL}
	cr, err := az.Rotate(context.Background(), "cabc", Credentials{})
	if err != nil || !strings.Contains(cr.ConnectionString, "sig=1") {
		t.Fatalf("%+v %v", cr, err)
	}
	if err := az.Revoke(context.Background(), "cabc", cr); err != nil {
		t.Fatal(err)
	}
}
