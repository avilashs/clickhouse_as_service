package clickhouse

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/avilashs/clickhouse_as_service/internal/engine"
	"github.com/avilashs/clickhouse_as_service/internal/model"
)

func s3Cell() model.Cell {
	c := testInput().Cell
	c.Storage = model.CellStorage{
		SSDClass: "premium-ssd-v2", NVMeClass: "local-nvme",
		Object: &model.ObjectStoreTarget{Kind: model.ObjectS3, Endpoint: "http://store.basalt-system.svc:3900", Host: "store.basalt-system.svc", Port: 3900,
			EgressNamespace: "basalt-system", EgressPodSelector: map[string]string{"app": "backup-store"}},
	}
	return c
}

func fieldErrs(errs []engine.FieldError) string {
	var out []string
	for _, e := range errs {
		out = append(out, e.Field+": "+e.Message)
	}
	return strings.Join(out, "; ")
}

func TestStorageValidation(t *testing.T) {
	cell := s3Cell()
	shared := testInput().Cluster.Spec
	dedicated := dedicatedInput().Cluster.Spec
	cases := []struct {
		name    string
		spec    func() model.ClusterSpec
		cell    func() model.Cell
		wantErr string // "" = valid
	}{
		{"default is ssd", func() model.ClusterSpec { return shared }, s3Cell, ""},
		{"ssd explicit", func() model.ClusterSpec { s := shared; s.Storage = model.StorageSSD; return s }, s3Cell, ""},
		{"object on shared", func() model.ClusterSpec { s := shared; s.Storage = model.StorageObject; return s }, s3Cell, ""},
		{"object on dedicated", func() model.ClusterSpec { s := dedicated; s.Storage = model.StorageObject; return s }, s3Cell, ""},
		{"object without a store", func() model.ClusterSpec { s := shared; s.Storage = model.StorageObject; return s },
			func() model.Cell { c := s3Cell(); c.Storage.Object = nil; return c }, "offers no object storage"},
		{"nvme on dedicated", func() model.ClusterSpec { s := dedicated; s.Storage = model.StorageNVMe; return s }, s3Cell, ""},
		{"nvme on shared", func() model.ClusterSpec { s := shared; s.Storage = model.StorageNVMe; return s }, s3Cell, "dedicated tier only"},
		{"nvme larger than the drive", func() model.ClusterSpec { s := dedicated; s.Storage = model.StorageNVMe; s.StorageGiB = 21; return s }, s3Cell, "at most 20 GiB"},
		{"nvme with one replica", func() model.ClusterSpec {
			s := dedicated
			s.Storage, s.ReplicasPerShard = model.StorageNVMe, 1
			return s
		}, s3Cell, "at least 2 replicas"},
		{"nvme without the class", func() model.ClusterSpec { s := dedicated; s.Storage = model.StorageNVMe; return s },
			func() model.Cell { c := s3Cell(); c.Storage.NVMeClass = ""; return c }, "offers no local NVMe"},
		{"unknown backend", func() model.ClusterSpec { s := shared; s.Storage = "tape"; return s }, s3Cell, "must be one of"},
	}
	_ = cell
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			errs := fieldErrs(Engine{}.Validate(tc.spec(), tc.cell()))
			if tc.wantErr == "" && errs != "" {
				t.Fatalf("want valid, got %s", errs)
			}
			if tc.wantErr != "" && !strings.Contains(errs, tc.wantErr) {
				t.Fatalf("want an error containing %q, got %q", tc.wantErr, errs)
			}
		})
	}
}

func TestStorageCannotChangeInPlace(t *testing.T) {
	cur := testInput().Cluster.Spec
	next := cur
	next.Storage = model.StorageObject
	if !strings.Contains(fieldErrs(Engine{}.ValidateUpdate(cur, next, s3Cell())), "cannot be changed in place") {
		t.Fatal("changing the storage backend must be refused")
	}
	// a spec written before ADR-0009 (no storage field) is ssd: naming ssd is no change
	next = cur
	next.Storage = model.StorageSSD
	next.ServerVersion, next.KeeperVersion = "26.8.36.3", cur.ServerVersion
	if errs := (Engine{}).ValidateUpdate(cur, next, s3Cell()); len(errs) > 0 {
		t.Fatalf("ssd and unset are the same backend: %s", fieldErrs(errs))
	}
}

func objectOf(d engine.Desired, kind, name string) engine.Object {
	for _, o := range d.Objects {
		if o["kind"] == kind && (name == "" || o["metadata"].(map[string]any)["name"] == name) {
			return o
		}
	}
	return nil
}

func TestRenderObjectStorage(t *testing.T) {
	in := testInput()
	in.Cell = s3Cell()
	in.Cluster.Spec.Storage = model.StorageObject
	d, err := Engine{}.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	all, _ := json.Marshal(d.Objects)
	// credentials only as references the control plane resolves when it serves the desired state
	sec := objectOf(d, "Secret", objectSecret)
	if sec == nil {
		t.Fatal("no object-store Secret")
	}
	sd := sec["stringData"].(map[string]any)
	if sd["access_key"] != "{{secret:clusters/"+in.Cluster.ID+"/object/access-key}}" || sd["secret_key"] != "{{secret:clusters/"+in.Cluster.ID+"/object/secret-key}}" {
		t.Fatalf("secret data %v", sd)
	}
	chi := objectOf(d, "ClickHouseInstallation", "")
	spec := chi["spec"].(map[string]any)
	xml := spec["configuration"].(map[string]any)["files"].(map[string]any)[objectConfigFile].(string)
	for _, want := range []string{
		"<type>s3</type>", `<endpoint from_env="BASALT_OBJECT_ENDPOINT"/>`, `<access_key_id from_env="BASALT_OBJECT_ACCESS_KEY"/>`,
		"<type>cache</type>", "<max_size>2684354560</max_size>", // half of the 5 GiB volume
		"<storage_policy>object</storage_policy>",
		"<allow_remote_fs_zero_copy_replication>0</allow_remote_fs_zero_copy_replication>",
	} {
		if !strings.Contains(xml, want) {
			t.Errorf("storage config lacks %s:\n%s", want, xml)
		}
	}
	pod := spec["templates"].(map[string]any)["podTemplates"].([]any)[0].(map[string]any)["spec"].(map[string]any)
	env, _ := json.Marshal(pod["containers"].([]any)[0].(map[string]any)["env"])
	if !strings.Contains(string(env), `"value":"http://store.basalt-system.svc:3900/basalt-`+in.Cluster.ID+`/$(BASALT_POD_NAME)/"`) {
		t.Errorf("every replica must write under its own prefix of the cluster's bucket: %s", env)
	}
	if !strings.Contains(string(env), `"fieldPath":"metadata.name"`) {
		t.Errorf("pod name must come from the downward API: %s", env)
	}
	// egress to the store, and the cache volume on the SSD class
	if !strings.Contains(string(all), `"app":"backup-store"`) || !strings.Contains(string(all), `"port":3900`) {
		t.Error("server pods need egress to the object store")
	}
	pvc, _ := json.Marshal(spec["templates"].(map[string]any)["volumeClaimTemplates"])
	if !strings.Contains(string(pvc), `"storageClassName":"premium-ssd-v2"`) {
		t.Errorf("the cache volume goes on the SSD class: %s", pvc)
	}
	// nothing secret in the rendered state
	for _, leak := range []string{"secret_access_key>", "AccountKey=", "SharedAccessSignature="} {
		if strings.Contains(string(all), leak+"x") {
			t.Errorf("credential material in the render: %s", leak)
		}
	}
}

func TestRenderAzureObjectStorage(t *testing.T) {
	in := testInput()
	in.Cell = s3Cell()
	in.Cell.Storage.Object = &model.ObjectStoreTarget{Kind: model.ObjectAzure, Endpoint: "https://acct.blob.core.windows.net", Host: "acct.blob.core.windows.net", Port: 443, EgressCIDRs: []string{"10.9.0.0/24"}}
	in.Cluster.Spec.Storage = model.StorageObject
	d, err := Engine{}.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	sec := objectOf(d, "Secret", objectSecret)["stringData"].(map[string]any)
	if sec["connection_string"] != "{{secret:clusters/"+in.Cluster.ID+"/object/connection-string|xml}}" || len(sec) != 1 {
		t.Fatalf("azure secret %v", sec)
	}
	xml := objectOf(d, "ClickHouseInstallation", "")["spec"].(map[string]any)["configuration"].(map[string]any)["files"].(map[string]any)[objectConfigFile].(string)
	for _, want := range []string{"<type>azure_blob_storage</type>", `<connection_string from_env="BASALT_OBJECT_CONNECTION_STRING"/>`, "<container_name>basalt-" + in.Cluster.ID + "</container_name>"} {
		if !strings.Contains(xml, want) {
			t.Errorf("azure config lacks %s", want)
		}
	}
	all, _ := json.Marshal(d.Objects)
	if !strings.Contains(string(all), `"cidr":"10.9.0.0/24"`) || !strings.Contains(string(all), `"port":443`) {
		t.Error("server pods need egress to the storage account's address range")
	}
}

func TestRenderNVMeAndSSDClasses(t *testing.T) {
	in := dedicatedInput()
	in.Cell = s3Cell()
	in.Cluster.Spec.Storage = model.StorageNVMe
	d, err := Engine{}.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	chi := objectOf(d, "ClickHouseInstallation", "")
	pvc, _ := json.Marshal(chi["spec"].(map[string]any)["templates"].(map[string]any)["volumeClaimTemplates"])
	if !strings.Contains(string(pvc), `"storageClassName":"local-nvme"`) {
		t.Fatalf("nvme volume class: %s", pvc)
	}
	if objectOf(d, "Secret", objectSecret) != nil {
		t.Fatal("no object credentials for an nvme cluster")
	}
	all, _ := json.Marshal(d.Objects)
	if strings.Contains(string(all), objectConfigFile) {
		t.Fatal("no object storage config for an nvme cluster")
	}
	in.Cluster.Spec.Storage = model.StorageSSD
	d, _ = Engine{}.Render(in)
	pvc, _ = json.Marshal(objectOf(d, "ClickHouseInstallation", "")["spec"].(map[string]any)["templates"].(map[string]any)["volumeClaimTemplates"])
	if !strings.Contains(string(pvc), `"storageClassName":"premium-ssd-v2"`) {
		t.Fatalf("ssd volume class: %s", pvc)
	}
}

// System logs stay on the replica's volume in an object cluster (live finding: in the bucket they
// made most of the writes), and only there.
func TestObjectClusterSystemLogsStayLocal(t *testing.T) {
	in := testInput()
	in.Cell = s3Cell()
	in.Cluster.Spec.Storage = model.StorageObject
	s := serverSettings(namesFor(in.Cluster.ID), in.Cluster, model.Sizes["t-2"], in.Cell)
	for _, tbl := range SystemLogTables() {
		if e, ok := s[tbl+"/engine"].(string); ok {
			if !strings.HasSuffix(e, "SETTINGS storage_policy = 'default'") {
				t.Errorf("%s engine keeps the default policy: %q", tbl, e)
			}
			if _, both := s[tbl+"/storage_policy"]; both {
				t.Errorf("%s has an engine and a storage_policy element, which ClickHouse rejects", tbl)
			}
			continue
		}
		if s[tbl+"/storage_policy"] != "default" {
			t.Errorf("%s is not pinned to the local policy", tbl)
		}
	}
	in.Cluster.Spec.Storage = model.StorageSSD
	s = serverSettings(namesFor(in.Cluster.ID), in.Cluster, model.Sizes["t-2"], in.Cell)
	for k, v := range s {
		if strings.HasSuffix(k, "/storage_policy") || strings.Contains(fmt_(v), "storage_policy") {
			t.Errorf("ssd cluster got %s = %v", k, v)
		}
	}
}

func fmt_(v any) string { b, _ := json.Marshal(v); return string(b) }

// An AWS cell: virtual-hosted addressing, the cell's bucket prefix, egress by CIDR on 443.
func TestRenderAWSObjectStorage(t *testing.T) {
	in := testInput()
	in.Cell = s3Cell()
	in.Cell.Storage.Object = &model.ObjectStoreTarget{Kind: model.ObjectS3, Endpoint: "https://s3.ap-south-1.amazonaws.com",
		Host: "s3.ap-south-1.amazonaws.com", Port: 443, Region: "ap-south-1", BucketPrefix: "acme-basalt-", VirtualHosted: true,
		EgressCIDRs: []string{"52.219.0.0/16"}}
	in.Cluster.Spec.Storage = model.StorageObject
	d, err := Engine{}.Render(in)
	if err != nil {
		t.Fatal(err)
	}
	all, _ := json.Marshal(d.Objects)
	want := `"value":"https://acme-basalt-` + in.Cluster.ID + `.s3.ap-south-1.amazonaws.com/$(BASALT_POD_NAME)/"`
	if !strings.Contains(string(all), want) {
		t.Errorf("endpoint: want %s", want)
	}
	chi := objectOf(d, "ClickHouseInstallation", "")
	xml := chi["spec"].(map[string]any)["configuration"].(map[string]any)["files"].(map[string]any)[objectConfigFile].(string)
	if !strings.Contains(xml, "<region>ap-south-1</region>") {
		t.Errorf("region not rendered:\n%s", xml)
	}
	if !strings.Contains(string(all), `"cidr":"52.219.0.0/16"`) || !strings.Contains(string(all), `"port":443`) {
		t.Error("egress to the S3 ranges on 443 missing")
	}
}

// Each credential generation renders its own Secret, and the servers refer to it by name, so a
// rotation changes the pod template. Generation 0 keeps the original name (no restart on upgrade).
func TestRenderObjectKeyGenerations(t *testing.T) {
	in := testInput()
	in.Cell = s3Cell()
	in.Cluster.Spec.Storage = model.StorageObject
	render := func(gen int64) (map[string]any, string) {
		in.Cluster.ObjectKeyGeneration = gen
		d, err := Engine{}.Render(in)
		if err != nil {
			t.Fatal(err)
		}
		var sec map[string]any
		for _, o := range d.Objects {
			if o["kind"] == "Secret" {
				if md := o["metadata"].(map[string]any); md["labels"].(map[string]any)[engine.LabelObjectKeyGeneration] != nil {
					sec = o
				}
			}
		}
		chi, _ := json.Marshal(objectOf(d, "ClickHouseInstallation", ""))
		return sec, string(chi)
	}
	s0, chi0 := render(0)
	if s0["metadata"].(map[string]any)["name"] != objectSecret || !strings.Contains(chi0, `"name":"`+objectSecret+`"`) {
		t.Errorf("generation 0 must keep the original Secret name")
	}
	s2, chi2 := render(2)
	md := s2["metadata"].(map[string]any)
	if md["name"] != objectSecret+"-g2" || md["labels"].(map[string]any)[engine.LabelObjectKeyGeneration] != "2" {
		t.Errorf("generation 2 Secret %v", md)
	}
	sd := s2["stringData"].(map[string]any)
	if sd["access_key"] != "{{secret:clusters/"+in.Cluster.ID+"/object/g2/access-key}}" {
		t.Errorf("generation 2 refers to %v", sd["access_key"])
	}
	if !strings.Contains(chi2, `"name":"`+objectSecret+`-g2"`) || strings.Contains(chi2, `"name":"`+objectSecret+`"`) {
		t.Error("the servers must read the generation-2 Secret and only it")
	}
	if chi0 == chi2 {
		t.Error("a rotation must change the pod template")
	}
}
