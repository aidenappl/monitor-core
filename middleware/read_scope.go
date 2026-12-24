package middleware

import (
	"net/http"

	"github.com/gorilla/mux"
)

// readScopeRoutes is everything a `read` API key may call (APL-1130), keyed by
// method and the mux route template. It is an allowlist on purpose: a route
// added to router.go is refused to read keys until someone adds it here, so a
// new write can never become reachable by a query-only credential by accident.
//
// The set is monitor-mcp's read tools (events, labels and data keys, analytics,
// timeseries, compare, issues and their events/timeline/history/links, alert
// rules and history, services and service repos/groups) plus the read-only
// dashboards and views the UI shows. The POST routes are queries with a JSON
// body, not writes. Deliberately absent:
//   - /v1/api-keys, every method: a read key can neither list nor mint keys.
//   - notification channels and policies: their bodies can carry webhook
//     URLs and other delivery secrets.
//   - /v1/events/stream and /v1/alerts/stream: long-lived SSE, not a tool.
//   - /v1/alert-rules/preview-routing: reads policies (see above).
//
// /health is outside /v1 and needs no key.
var readScopeRoutes = map[string]map[string]bool{
	http.MethodGet: set(
		"/v1/zones",
		"/v1/zones/{zone}/projects",
		"/v1/events",
		"/v1/labels/{label}/values",
		"/v1/data/keys",
		"/v1/data/values",
		"/v1/analytics",
		"/v1/timeseries",
		"/v1/issues",
		"/v1/issues/{id}",
		"/v1/issues/{id}/events",
		"/v1/issues/{id}/timeline",
		"/v1/issues/{id}/history",
		"/v1/issues/{id}/links",
		"/v1/alert-rules",
		"/v1/alert-rules/{id}",
		"/v1/alert-history",
		"/v1/service-repos",
		"/v1/service-repos/{service}",
		"/v1/service-groups",
		"/v1/dashboards",
		"/v1/dashboards/{id}",
		"/v1/views",
	),
	http.MethodPost: set(
		"/v1/analytics",
		"/v1/timeseries",
		"/v1/topn",
		"/v1/gauge",
		"/v1/compare",
	),
}

func set(paths ...string) map[string]bool {
	m := make(map[string]bool, len(paths))
	for _, p := range paths {
		m[p] = true
	}
	return m
}

// readScopeAllows answers whether a read key may make this request. It needs
// the matched route, which gorilla/mux has set by the time subrouter
// middleware runs; no match (or no template) is a refusal. HEAD is answered
// like GET.
func readScopeAllows(r *http.Request) bool {
	route := mux.CurrentRoute(r)
	if route == nil {
		return false
	}
	tpl, err := route.GetPathTemplate()
	if err != nil {
		return false
	}
	return ReadScopeAllows(r.Method, tpl)
}

// ReadScopeAllows is the allowlist lookup by method and route template,
// exported so the router test can check it against the real route table.
func ReadScopeAllows(method, template string) bool {
	if method == http.MethodHead {
		method = http.MethodGet
	}
	return readScopeRoutes[method][template]
}

// ReadScopeRoutes lists the allowlist as method → templates, for that test.
func ReadScopeRoutes() map[string][]string {
	out := map[string][]string{}
	for m, ts := range readScopeRoutes {
		for t := range ts {
			out[m] = append(out[m], t)
		}
	}
	return out
}
