package model

// StorageBackend is where a cluster keeps its table data (ADR-0009). It is chosen at creation and
// never changes in place.
type StorageBackend string

const (
	// StorageSSD: one network block volume per replica (Azure Premium SSD v2, AWS EBS; local-path on kind).
	StorageSSD StorageBackend = "ssd"
	// StorageNVMe: the node's local NVMe, as a node-bound volume. Dedicated tier only: the data does
	// not survive the node, so a replacement replica re-fetches from the others.
	StorageNVMe StorageBackend = "nvme"
	// StorageObject: an object store (S3-compatible or Azure Blob), one bucket per cluster; the
	// replica's volume holds only metadata, temporary data and a read cache.
	StorageObject StorageBackend = "object"
)

// StorageBackends lists the valid values, in the order the API documents them.
var StorageBackends = []StorageBackend{StorageSSD, StorageNVMe, StorageObject}

// Backend returns the spec's storage backend; specs written before ADR-0009 have none and are SSD.
func (s ClusterSpec) Backend() StorageBackend {
	if s.Storage == "" {
		return StorageSSD
	}
	return s.Storage
}

// CellStorage is what a cell offers for each backend.
type CellStorage struct {
	// SSDClass is the StorageClass of network volumes ("" = the cluster's default class).
	SSDClass string `json:"ssdClass,omitempty"`
	// NVMeClass is the StorageClass of local NVMe volumes ("" = the cell offers no NVMe backend).
	NVMeClass string `json:"nvmeClass,omitempty"`
	// Object is the cell's object store (nil = the cell offers no object backend).
	Object *ObjectStoreTarget `json:"object,omitempty"`
}

// ObjectStore kinds.
const (
	ObjectS3    = "s3"    // any S3-compatible store (AWS S3, Garage, ...)
	ObjectAzure = "azure" // Azure Blob Storage
)

// ObjectStoreTarget is where a cell's object-storage clusters keep their data. Each cluster gets its
// own bucket (or container) named ObjectBucket(clusterID) and credentials limited to it.
type ObjectStoreTarget struct {
	Kind string `json:"kind"` // ObjectS3 | ObjectAzure
	// Endpoint is the base URL the servers use: http(s)://host:port for S3 (path-style), or
	// https://<account>.blob.core.windows.net for Azure.
	Endpoint string `json:"endpoint"`
	Host     string `json:"host"`
	Port     int    `json:"port"`
	Region   string `json:"region,omitempty"` // S3 signing region
	// Egress is who the NetworkPolicy lets server pods reach: an in-cluster Service, or CIDRs.
	EgressNamespace   string            `json:"egressNamespace,omitempty"`
	EgressPodSelector map[string]string `json:"egressPodSelector,omitempty"`
	EgressCIDRs       []string          `json:"egressCidrs,omitempty"`
}

// ObjectBucket is the bucket (S3) or container (Azure) of one cluster: lowercase, 3 to 63
// characters, valid in both.
func ObjectBucket(clusterID string) string { return "basalt-" + clusterID }

// Object-store secret names in the control plane's secret store.
func ObjectAccessKeySecret(clusterID string) string {
	return "clusters/" + clusterID + "/object/access-key"
}
func ObjectSecretKeySecret(clusterID string) string {
	return "clusters/" + clusterID + "/object/secret-key"
}

// ObjectConnectionStringSecret holds an Azure connection string (endpoint and container SAS).
func ObjectConnectionStringSecret(clusterID string) string {
	return "clusters/" + clusterID + "/object/connection-string"
}
