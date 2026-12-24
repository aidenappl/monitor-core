package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/aidenappl/monitor-core/env"
	"github.com/aidenappl/monitor-core/middleware"
	"github.com/gorilla/mux"
)

// TestReadScopeAllowlistMatchesTheRouter pins the read-key allowlist
// (APL-1130) to the real route table: every entry names a route that exists
// with that method, none is under /v1/api-keys, and no PUT, PATCH or DELETE is
// ever on it. A renamed route therefore fails here instead of silently
// locking read keys out, and a write can't be allowlisted by accident.
func TestReadScopeAllowlistMatchesTheRouter(t *testing.T) {
	registered := map[string]bool{}
	_ = buildRouter(env.RoleBoth).Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
		tpl, err := route.GetPathTemplate()
		if err != nil {
			return nil
		}
		methods, _ := route.GetMethods()
		for _, m := range methods {
			registered[m+" "+tpl] = true
		}
		return nil
	})

	for method, tpls := range middleware.ReadScopeRoutes() {
		switch method {
		case http.MethodGet, http.MethodPost:
		default:
			t.Errorf("read scope allows %s, want only GET and the read-only POST queries", method)
		}
		for _, tpl := range tpls {
			if !registered[method+" "+tpl] {
				t.Errorf("read scope allows %s %s, which the router does not register", method, tpl)
			}
			if strings.HasPrefix(tpl, "/v1/api-keys") {
				t.Errorf("read scope allows %s %s: key management must stay admin-only", method, tpl)
			}
		}
	}
}
