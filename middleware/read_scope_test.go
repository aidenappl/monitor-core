package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aidenappl/monitor-core/apikeys"
	"github.com/aidenappl/monitor-core/scope"
	"github.com/gorilla/mux"
)

// withStoredKeys makes validateKey answer for the given raw keys only, for
// the duration of a test, so each scope can be exercised without MariaDB.
func withStoredKeys(t *testing.T, keys map[string]apikeys.Identity) {
	t.Helper()
	prev := validateKey
	validateKey = func(raw string) (apikeys.Identity, bool) {
		id, ok := keys[raw]
		return id, ok
	}
	t.Cleanup(func() { validateKey = prev })
}

// scopeRouter mirrors the real /v1 shape: a subrouter behind
// QueryAuthMiddleware, so mux has matched the route when the gate runs. Each
// handler records that it ran and the project it was given.
func scopeRouter(ran *bool, project *string) *mux.Router {
	r := mux.NewRouter()
	v1 := r.PathPrefix("/v1").Subrouter()
	v1.Use(QueryAuthMiddleware)
	h := func(w http.ResponseWriter, r *http.Request) {
		*ran = true
		*project, _ = scope.GetProject(r.Context())
		w.WriteHeader(http.StatusOK)
	}
	for _, rt := range []struct{ method, path string }{
		{http.MethodGet, "/events"},
		{http.MethodGet, "/issues"},
		{http.MethodGet, "/issues/{id}"},
		{http.MethodPut, "/issues/{id}"},
		{http.MethodPost, "/issues/bulk"},
		{http.MethodGet, "/issues/{id}/timeline"},
		{http.MethodPost, "/issues/{id}/comments"},
		{http.MethodDelete, "/issues/{id}/comments/{commentID}"},
		{http.MethodPost, "/analytics"},
		{http.MethodPost, "/compare"},
		{http.MethodGet, "/alert-rules"},
		{http.MethodPost, "/alert-rules"},
		{http.MethodPost, "/alert-rules/{id}/test"},
		{http.MethodGet, "/notification-channels"},
		{http.MethodGet, "/api-keys"},
		{http.MethodPost, "/api-keys"},
		{http.MethodPut, "/api-keys/{id}"},
		{http.MethodDelete, "/api-keys/{id}"},
		{http.MethodGet, "/unlisted"},
	} {
		v1.HandleFunc(rt.path, h).Methods(rt.method)
	}
	return r
}

const (
	readRaw   = "raw-read-key"
	adminRaw  = "raw-admin-key"
	ingestRaw = "raw-ingest-key"
)

func seedScopes(t *testing.T) {
	withStoredKeys(t, map[string]apikeys.Identity{
		readRaw:   {ID: "k-read", Name: "agents-runner", Scope: apikeys.ScopeRead, ProjectID: 2, ProjectSlug: "payments"},
		adminRaw:  {ID: "k-admin", Name: "monitor-mcp", Scope: apikeys.ScopeAdmin, ProjectID: 2, ProjectSlug: "payments"},
		ingestRaw: {ID: "k-ingest", Name: "go-monitor", Scope: apikeys.ScopeIngest, ProjectID: 2, ProjectSlug: "payments"},
	})
}

func send(r http.Handler, method, path, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.Header.Set("X-Api-Key", key)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func TestReadKeyQueriesItsOwnProject(t *testing.T) {
	seedScopes(t)
	for _, c := range []struct{ method, path string }{
		{http.MethodGet, "/v1/events"},
		{http.MethodGet, "/v1/issues"},
		{http.MethodGet, "/v1/issues/42"},
		{http.MethodHead, "/v1/issues/42"},
		{http.MethodGet, "/v1/issues/42/timeline"},
		{http.MethodPost, "/v1/analytics"},
		{http.MethodPost, "/v1/compare"},
		{http.MethodGet, "/v1/alert-rules"},
	} {
		var ran bool
		var project string
		// HEAD is served by mux only where GET is registered with HEAD too;
		// register it so the gate, not mux, is what is under test.
		r := scopeRouter(&ran, &project)
		if c.method == http.MethodHead {
			r = mux.NewRouter()
			v1 := r.PathPrefix("/v1").Subrouter()
			v1.Use(QueryAuthMiddleware)
			v1.HandleFunc("/issues/{id}", func(w http.ResponseWriter, r *http.Request) {
				ran = true
				project, _ = scope.GetProject(r.Context())
			}).Methods(http.MethodGet, http.MethodHead)
		}
		rec := send(r, c.method, c.path, readRaw)
		if rec.Code != http.StatusOK || !ran {
			t.Errorf("%s %s: status %d, ran %v; want 200 and the handler run", c.method, c.path, rec.Code, ran)
		}
		if project != "payments" {
			t.Errorf("%s %s: project %q, want the key's own (payments)", c.method, c.path, project)
		}
	}
}

func TestReadKeyIsRefusedWritesAndKeyManagement(t *testing.T) {
	seedScopes(t)
	for _, c := range []struct{ method, path string }{
		{http.MethodPut, "/v1/issues/42"},
		{http.MethodPost, "/v1/issues/bulk"},
		{http.MethodPost, "/v1/issues/42/comments"},
		{http.MethodDelete, "/v1/issues/42/comments/7"},
		{http.MethodPost, "/v1/alert-rules"},
		{http.MethodPost, "/v1/alert-rules/9/test"},
		{http.MethodGet, "/v1/notification-channels"},
		{http.MethodGet, "/v1/api-keys"},
		{http.MethodPost, "/v1/api-keys"},
		{http.MethodPut, "/v1/api-keys/k-read"},
		{http.MethodDelete, "/v1/api-keys/k-read"},
		{http.MethodGet, "/v1/unlisted"},
	} {
		var ran bool
		var project string
		rec := send(scopeRouter(&ran, &project), c.method, c.path, readRaw)
		if rec.Code != http.StatusForbidden || ran {
			t.Errorf("%s %s: status %d, ran %v; want 403 before any handler", c.method, c.path, rec.Code, ran)
		}
	}
}

// The new branch must not change what the other scopes can do.
func TestAdminAndIngestKeysAreUnchanged(t *testing.T) {
	seedScopes(t)
	var ran bool
	var project string
	if rec := send(scopeRouter(&ran, &project), http.MethodPost, "/v1/api-keys", adminRaw); rec.Code != http.StatusOK || !ran {
		t.Errorf("admin POST /v1/api-keys: status %d, ran %v; want 200", rec.Code, ran)
	}
	ran = false
	if rec := send(scopeRouter(&ran, &project), http.MethodGet, "/v1/issues", ingestRaw); rec.Code != http.StatusForbidden || ran {
		t.Errorf("ingest GET /v1/issues: status %d, ran %v; want 403", rec.Code, ran)
	}
}

func TestReadScopeAllowsNeedsAMatchedRoute(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/v1/issues", nil)
	if readScopeAllows(req) {
		t.Fatal("a request with no matched mux route must be refused")
	}
}
