package clickhouse

import (
	"fmt"
	"strings"

	"github.com/avilashs/clickhouse_as_service/internal/engine"
	"github.com/avilashs/clickhouse_as_service/internal/model"
)

// Storage backends (ADR-0009): where a cluster's table data lives.

const (
	objectSecret     = engine.ObjectKeySecretGen0 // Kubernetes Secret with the cluster's object-store credentials (generation 0)
	objectConfigFile = "basalt-object-storage.xml"
	objectPolicy     = "object"
	objectDisk       = "object"
	objectCacheDisk  = "object_cache"

	envObjectEndpoint   = "BASALT_OBJECT_ENDPOINT"
	envObjectAccessKey  = "BASALT_OBJECT_ACCESS_KEY"
	envObjectSecretKey  = "BASALT_OBJECT_SECRET_KEY"
	envObjectConnString = "BASALT_OBJECT_CONNECTION_STRING"
	envPodName          = "BASALT_POD_NAME"
)

func validateStorage(spec model.ClusterSpec, size model.Size, cell model.Cell) []engine.FieldError {
	var errs []engine.FieldError
	bad := func(msg string) { errs = append(errs, engine.FieldError{Field: "storage", Message: msg}) }
	switch spec.Backend() {
	case model.StorageSSD:
	case model.StorageNVMe:
		switch {
		case spec.Tier != model.TierDedicated:
			bad("local NVMe is offered on the dedicated tier only: the data stays on one node, which a shared node cannot promise")
		case size.LocalNVMeGiB == 0:
			bad(fmt.Sprintf("size %s has no local NVMe; choose a size with localNVMeGiB (see GET /v1/sizes)", size.Name))
		case spec.StorageGiB > size.LocalNVMeGiB:
			errs = append(errs, engine.FieldError{Field: "storageGiB", Message: fmt.Sprintf("at most %d GiB on the NVMe of size %s", size.LocalNVMeGiB, size.Name)})
		}
		if spec.ReplicasPerShard < 2 {
			errs = append(errs, engine.FieldError{Field: "replicasPerShard", Message: "local NVMe needs at least 2 replicas per shard: a lost node loses its data, and only another replica can restore it"})
		}
		if cell.Storage.NVMeClass == "" {
			bad("this cell offers no local NVMe storage")
		}
	case model.StorageObject:
		o := cell.Storage.Object
		switch {
		case o == nil:
			bad("this cell offers no object storage")
		case o.Kind != model.ObjectS3 && o.Kind != model.ObjectAzure:
			bad(fmt.Sprintf("the cell's object store has an unknown kind %q", o.Kind))
		}
	default:
		bad(fmt.Sprintf("must be one of %v", model.StorageBackends))
	}
	return errs
}

// storageClass is the StorageClass of the replica's volume: the local NVMe class, or the network
// SSD class (for "object" the volume holds metadata and the cache). "" leaves the cluster's default.
func storageClass(spec model.ClusterSpec, cell model.Cell) string {
	if spec.Backend() == model.StorageNVMe {
		return cell.Storage.NVMeClass
	}
	return cell.Storage.SSDClass
}

// objectSecretObj holds the cluster's object-store credentials as secret references; the control
// plane resolves them only when the cell agent fetches the desired state.
// objectSecretName is the Kubernetes Secret of one credential generation. Each rotation renders a
// new name, so the server pod template changes (the operator restarts the replicas one at a time)
// and a pod can only ever start with the new credentials: until that Secret exists, it waits.
// Generation 0 keeps the name it always had, so clusters created before rotation do not restart.
func objectSecretName(gen int64) string {
	if gen == 0 {
		return objectSecret
	}
	return fmt.Sprintf("%s-g%d", objectSecret, gen)
}

func objectSecretObj(n names, cell model.Cell, gen int64) engine.Object {
	data := map[string]any{}
	names := model.ObjectSecrets(n.id, gen)
	if cell.Storage.Object.Kind == model.ObjectAzure {
		// the server pastes it into its XML config through from_env, unescaped: a SAS has "&"
		data["connection_string"] = engine.SecretXMLRef(names.ConnectionString)
	} else {
		data["access_key"] = engine.SecretRef(names.AccessKey)
		data["secret_key"] = engine.SecretRef(names.SecretKey)
	}
	l := labels(n, "credentials")
	l[engine.LabelObjectKeyGeneration] = fmt.Sprint(gen)
	return engine.Object{
		"apiVersion": "v1", "kind": "Secret",
		"metadata":   map[string]any{"name": objectSecretName(gen), "namespace": n.ns, "labels": l},
		"type":       "Opaque",
		"stringData": data,
	}
}

// objectEnv is the server container's environment for the object disk: credentials from the Secret,
// and an endpoint that gives every replica its own prefix in the cluster's bucket.
func objectEnv(n names, cell model.Cell, gen int64) []any {
	o := cell.Storage.Object
	fromSecret := func(name, key string) any {
		return map[string]any{"name": name, "valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": objectSecretName(gen), "key": key}}}
	}
	env := []any{map[string]any{"name": envPodName, "valueFrom": map[string]any{"fieldRef": map[string]any{"fieldPath": "metadata.name"}}}}
	if o.Kind == model.ObjectAzure {
		return append(env, fromSecret(envObjectConnString, "connection_string"))
	}
	endpoint := strings.TrimSuffix(o.Endpoint, "/") + "/" + o.Bucket(n.id) + "/$(" + envPodName + ")/"
	if o.VirtualHosted { // https://<bucket>.s3.<region>.amazonaws.com/<pod>/
		scheme, host, _ := strings.Cut(strings.TrimSuffix(o.Endpoint, "/"), "://")
		endpoint = scheme + "://" + o.Bucket(n.id) + "." + host + "/$(" + envPodName + ")/"
	}
	return append(env,
		map[string]any{"name": envObjectEndpoint, "value": endpoint},
		fromSecret(envObjectAccessKey, "access_key"),
		fromSecret(envObjectSecretKey, "secret_key"))
}

// objectStorageXML configures the object disk, a cache over it on the replica's volume, and makes
// that the default storage policy of new MergeTree tables. No credential appears in it: the server
// reads them from the environment.
func objectStorageXML(n names, c model.Cluster, cell model.Cell) string {
	o := cell.Storage.Object
	var disk string
	if o.Kind == model.ObjectAzure {
		disk = fmt.Sprintf(`<type>azure_blob_storage</type>
        <connection_string from_env="%s"/>
        <container_name>%s</container_name>
        <container_already_exists>true</container_already_exists>`, envObjectConnString, o.Bucket(n.id))
	} else {
		region := o.Region
		if region == "" {
			region = "us-east-1"
		}
		disk = fmt.Sprintf(`<type>s3</type>
        <endpoint from_env="%s"/>
        <access_key_id from_env="%s"/>
        <secret_access_key from_env="%s"/>
        <region>%s</region>`, envObjectEndpoint, envObjectAccessKey, envObjectSecretKey, region)
	}
	cacheBytes := int64(c.Spec.StorageGiB) * gib / 2
	return fmt.Sprintf(`<clickhouse>
  <storage_configuration>
    <disks>
      <%[1]s>
        %[2]s
        <metadata_path>/var/lib/clickhouse/disks/%[1]s/</metadata_path>
      </%[1]s>
      <%[3]s>
        <type>cache</type>
        <disk>%[1]s</disk>
        <path>/var/lib/clickhouse/disks/%[3]s/</path>
        <max_size>%[4]d</max_size>
        <cache_on_write_operations>1</cache_on_write_operations>
      </%[3]s>
    </disks>
    <policies>
      <%[5]s><volumes><main><disk>%[3]s</disk></main></volumes></%[5]s>
    </policies>
  </storage_configuration>
  <merge_tree>
    <storage_policy>%[5]s</storage_policy>
    <!-- ADR-0009: never share parts between replicas through the object store -->
    <allow_remote_fs_zero_copy_replication>0</allow_remote_fs_zero_copy_replication>
  </merge_tree>
</clickhouse>
`, objectDisk, disk, objectCacheDisk, cacheBytes, objectPolicy)
}

// objectEgress lets server pods reach the cell's object store and nothing else outside the namespace.
func objectEgress(cell model.Cell) []any {
	o := cell.Storage.Object
	if o == nil {
		return nil
	}
	return egressTo(o.EgressNamespace, o.EgressPodSelector, o.EgressCIDRs, o.Port)
}

// egressTo is one NetworkPolicy egress rule to an in-cluster Service or to address ranges.
func egressTo(namespace string, podSelector map[string]string, cidrs []string, port int) []any {
	var to []any
	if namespace != "" {
		peer := fromNamespace(namespace)
		if len(podSelector) > 0 {
			sel := map[string]any{}
			for k, v := range podSelector {
				sel[k] = v
			}
			peer["podSelector"] = map[string]any{"matchLabels": sel}
		}
		to = append(to, peer)
	}
	for _, cidr := range cidrs {
		to = append(to, map[string]any{"ipBlock": map[string]any{"cidr": cidr}})
	}
	if len(to) == 0 || port == 0 {
		return nil
	}
	return []any{map[string]any{"to": to, "ports": tcp(port)}}
}

// systemLogsOnLocalDisk keeps the system log tables of an object cluster on the replica's own
// volume. merge_tree/storage_policy would otherwise put them in the bucket too, and they flush
// every few seconds and merge all the time: a live 2-replica cluster wrote ~13,000 objects per
// replica in its first minutes, most of them log parts, each a billed write on Azure and S3. The
// logs are per-replica diagnostics, so they gain nothing from the bucket. A table configured with
// an <engine> takes no separate storage_policy element, so its policy goes into the engine.
func systemLogsOnLocalDisk(s map[string]any) {
	for t := range systemLogTTLDays {
		if e, ok := s[t+"/engine"].(string); ok {
			s[t+"/engine"] = e + " SETTINGS storage_policy = 'default'"
			continue
		}
		s[t+"/storage_policy"] = "default"
	}
}
