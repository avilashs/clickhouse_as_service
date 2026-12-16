// Package engine defines the contract between the engine-neutral platform core and a database
// engine (ClickHouse now, Kafka later). Render and Observe are pure functions: the same input
// always yields the same output, which is what makes workflow activities idempotent and lets
// renders be golden-tested.
package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/avilashs/clickhouse_as_service/internal/model"
)

// Object is a Kubernetes object in unstructured form.
type Object = map[string]any

// CertRequest asks the cell agent to keep a TLS Secret (ca.crt, server.crt, server.key)
// signed by the cell CA, covering exactly DNSNames.
type CertRequest struct {
	Namespace  string   `json:"namespace"`
	SecretName string   `json:"secretName"`
	DNSNames   []string `json:"dnsNames"`
}

// NodePoolRequest asks the cell for nodes owned by one cluster (dedicated tier, design
// §8.2 R2). Cloud cells turn it into a Karpenter NodePool; local cells claim free kind
// nodes. Every node gets Labels and exactly one NoSchedule taint TaintKey=TaintValue.
type NodePoolRequest struct {
	Name         string            `json:"name"`
	Nodes        int               `json:"nodes"` // = server pods (surge is added by rotations)
	Zones        int               `json:"zones"` // spread nodes over this many zones
	InstanceType string            `json:"instanceType"`
	Labels       map[string]string `json:"labels"`
	TaintKey     string            `json:"taintKey"`
	TaintValue   string            `json:"taintValue"`
}

// SQLTarget tells the agent how to reach a cluster from inside the cell as the provider user.
type SQLTarget struct {
	Hosts       []string `json:"hosts"` // in-cluster DNS names, one per replica
	Port        int      `json:"port"`
	User        string   `json:"user"`
	PasswordRef string   `json:"passwordRef,omitempty"` // secret reference, resolved by the control plane when served
	// ClientCertificateCN: authenticate with a client certificate signed by the cell CA
	// (minted by the agent) instead of a password
	ClientCertificateCN string `json:"clientCertificateCN,omitempty"`
	CASecret            string `json:"caSecret"` // Secret in the cluster namespace holding ca.crt
}

// Desired is everything a cell agent needs to converge one cluster.
type Desired struct {
	ClusterID    string            `json:"clusterId"`
	Namespace    string            `json:"namespace"`
	Objects      []Object          `json:"objects"`             // applied in order with server-side apply
	Certificates []CertRequest     `json:"certificates"`        // ensured before Objects that mount them
	NodePools    []NodePoolRequest `json:"nodePools,omitempty"` // ensured before anything is scheduled
	SQL          *SQLTarget        `json:"sql,omitempty"`
	Bootstrap    []string          `json:"bootstrap,omitempty"` // idempotent SQL, run once per payload hash
	Expect       Expectation       `json:"expect"`
}

// PodExpect is what every pod of one role must be running before an update counts as done.
// The operator reports "Completed" before it has noticed a changed spec (M5), so Observe also
// compares the pods themselves with what was asked for.
type PodExpect struct {
	Role   string `json:"role"` // value of the pod label basalt.io/component
	Count  int    `json:"count"`
	Image  string `json:"image"`
	CPU    string `json:"cpu,omitempty"`    // requests; empty skips the check
	Memory string `json:"memory,omitempty"` // requests; empty skips the check
}

// PodInfo is what the agent saw on one pod of the cluster.
type PodInfo struct {
	Name   string `json:"name"`
	Role   string `json:"role"`
	Image  string `json:"image"`
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
	Ready  bool   `json:"ready"`
}

// Expectation is what Observe checks against.
type Expectation struct {
	Roles         []PodExpect `json:"roles,omitempty"`
	ServerVersion string      `json:"serverVersion,omitempty"` // what SELECT version() must return on every replica
	Pods          int         `json:"pods"`
	ServerHosts   int         `json:"serverHosts"` // hosts each replica must see in system.clusters
	KeeperNodes   int         `json:"keeperNodes"`
	PoolNodes     int         `json:"poolNodes,omitempty"` // dedicated: ready nodes in the cluster's pool
}

// Hash is a stable digest of the desired payload; unchanged hash = nothing to publish.
func (d Desired) Hash() string {
	b, err := json.Marshal(d)
	if err != nil {
		panic(err)
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

// HostProbe is the agent's in-cell SQL check of one replica.
type HostProbe struct {
	Host         string `json:"host"`
	OK           bool   `json:"ok"`
	ClusterHosts int    `json:"clusterHosts"`
	Version      string `json:"version,omitempty"`
	KeeperOK     bool   `json:"keeperOk"`
	Error        string `json:"error,omitempty"`
}

// Observed is what the agent reports for one cluster.
type Observed struct {
	ClusterID         string            `json:"clusterId"`
	AppliedGeneration int64             `json:"appliedGeneration"`
	AppliedHash       string            `json:"appliedHash"`
	NamespaceExists   bool              `json:"namespaceExists"`
	Objects           map[string]string `json:"objects"` // "Kind/name" -> status (e.g. CHI .status.status)
	PodsReady         int               `json:"podsReady"`
	PodsTotal         int               `json:"podsTotal"`
	PodList           []PodInfo         `json:"podList,omitempty"`
	BootstrapHash     string            `json:"bootstrapHash"` // payload hash whose bootstrap SQL succeeded
	Probes            []HostProbe       `json:"probes"`
	PoolNodes         int               `json:"poolNodes"` // nodes currently in the cluster's node pool
	Error             string            `json:"error,omitempty"`
	ObservedAt        time.Time         `json:"observedAt"`
}

// LabelObjectKeyGeneration marks a Secret that holds one generation of a cluster's object-store
// credentials (ADR-0009). The agent deletes those two or more generations behind the one desired.
const LabelObjectKeyGeneration = "basalt.io/object-key-generation"

// ObjectKeySecretGen0 is the Secret name of generation 0. Clusters created before rotation existed
// have it without the generation label; the agent treats it as generation 0.
const ObjectKeySecretGen0 = "basalt-object-store"

// Phase is the engine's verdict on observed state.
type Phase string

const (
	PhaseProgressing Phase = "Progressing"
	PhaseReady       Phase = "Ready"
	PhaseDegraded    Phase = "Degraded"
	PhaseGone        Phase = "Gone"
)

// Health is Observe's result.
type Health struct {
	Phase   Phase    `json:"phase"`
	Reasons []string `json:"reasons,omitempty"`
}

// FieldError is a validation failure on one request field.
type FieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

func (e FieldError) Error() string { return e.Field + ": " + e.Message }

// PlacementPlan is the capacity a cluster needs, reserved transactionally before provisioning.
type PlacementPlan struct {
	Pool        string `json:"pool"`
	MilliCPU    int64  `json:"milliCpu"`
	MemoryBytes int64  `json:"memoryBytes"`
	Pods        int    `json:"pods"`
}

// RenderInput is everything Render may depend on. Nothing else (no clock, no randomness).
type RenderInput struct {
	Cluster model.Cluster
	Cell    model.Cell
}

// Engine is implemented once per database engine.
type Engine interface {
	Kind() string
	Validate(spec model.ClusterSpec, cell model.Cell) []FieldError
	// ValidateUpdate checks a change of a live cluster's spec (it also applies Validate to next).
	ValidateUpdate(cur, next model.ClusterSpec, cell model.Cell) []FieldError
	PlanPlacement(spec model.ClusterSpec) (PlacementPlan, error)
	Render(in RenderInput) (Desired, error)
	Observe(desired Desired, generation int64, obs *Observed) Health
}

// Secret references. Render emits these placeholders instead of secret values; the control
// plane substitutes them only when serving desired state to the authenticated cell agent, so
// secret values are never stored in PostgreSQL (design §4).
var secretRefRE = regexp.MustCompile(`\{\{secret:([a-z0-9/_\-.]+)(\|sha256|\|xml)?\}\}`)

// SecretRef returns the placeholder for a secret value.
func SecretRef(name string) string { return "{{secret:" + name + "}}" }

// SecretSHA256Ref returns the placeholder for the hex SHA-256 of a secret value.
func SecretSHA256Ref(name string) string { return "{{secret:" + name + "|sha256}}" }

// SecretXMLRef returns the placeholder for a secret value escaped as XML text: for values that a
// server pastes into an XML configuration (ClickHouse's from_env does not escape what it inserts,
// so the "&" of an Azure SAS connection string breaks the whole config).
func SecretXMLRef(name string) string { return "{{secret:" + name + "|xml}}" }

// ResolveSecrets replaces every placeholder in s using lookup.
func ResolveSecrets(s string, lookup func(name string) (string, error)) (string, error) {
	var firstErr error
	out := secretRefRE.ReplaceAllStringFunc(s, func(m string) string {
		parts := secretRefRE.FindStringSubmatch(m)
		v, err := lookup(parts[1])
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("resolve secret %q: %w", parts[1], err)
			}
			return m
		}
		switch parts[2] {
		case "|sha256":
			sum := sha256.Sum256([]byte(v))
			return hex.EncodeToString(sum[:])
		case "|xml":
			var b strings.Builder
			_ = xml.EscapeText(&b, []byte(v))
			return b.String()
		}
		return v
	})
	return out, firstErr
}

// SecretNames lists the secret names referenced in s.
func SecretNames(s string) []string {
	var out []string
	for _, m := range secretRefRE.FindAllStringSubmatch(s, -1) {
		out = append(out, m[1])
	}
	return out
}
