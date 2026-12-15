package api

import (
	"errors"
	"net/http"

	"github.com/avilashs/clickhouse_as_service/internal/workflows"
)

// rotateStorageCredentials replaces an object cluster's store credentials now (ADR-0009), for
// example after a suspected leak; the platform also does it on a schedule. The replicas restart
// one at a time; a cluster with one replica is unavailable while its server restarts.
func (s *Server) rotateStorageCredentials(w http.ResponseWriter, r *http.Request, project string) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	id := r.PathValue("cluster")
	op, created, err := workflows.StartRotationOperation(r.Context(), s.Store, nil, project, id, key, requestHash(r.Method, r.URL.Path, nil))
	if errors.Is(err, workflows.ErrNotObjectCluster) {
		writeErr(w, 409, "CONFLICT", "the cluster keeps its data on its own volumes and has no storage credentials")
		return
	}
	if err != nil {
		s.storeErr(w, err)
		return
	}
	if created {
		_ = s.Store.Audit(r.Context(), "project:"+project, "cluster.rotate_storage_credentials", id, op.ID, nil)
	}
	s.startAndRespond(w, r, op)
}
