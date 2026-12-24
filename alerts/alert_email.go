package alerts

import (
	"fmt"
	"html"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/aidenappl/monitor-core/env"
	"github.com/aidenappl/monitor-core/structs"
)

// AlertMail is what an alert email says. Courier gets it as data for the org
// template `generic`; SMTP keeps renderAlertEmail's local HTML. Only the
// name, message and value are always known: a channel test has no rule, and
// Send from an older caller has nothing else.
type AlertMail struct {
	RuleID     string
	RuleName   string
	Status     string // "firing", "resolved", or "" (test)
	Priority   string
	Metric     string // count, sum, avg, ...
	Field      string
	Condition  string // gt, lt, ...
	Threshold  float64
	Value      float64
	WindowSecs uint32
	ForSecs    uint32
	Service    string
	Env        string
	At         time.Time
	Message    string
	Test       bool
}

// alertMailFor is the email for one routed alert.
func alertMailFor(ac *AlertContext, rule *structs.AlertRule, at time.Time) AlertMail {
	return AlertMail{
		RuleID:     rule.ID,
		RuleName:   ac.RuleName,
		Status:     ac.Status,
		Priority:   ac.Priority,
		Metric:     rule.Metric,
		Field:      rule.Field,
		Condition:  rule.Condition,
		Threshold:  rule.Threshold,
		Value:      ac.Value,
		WindowSecs: rule.EvaluationIntervalSecs,
		ForSecs:    rule.ForSeconds,
		Service:    ac.Service,
		Env:        ac.Env,
		At:         at,
		Message:    ac.Message,
	}
}

// testAlertMail is the channel test's email.
func testAlertMail(at time.Time) AlertMail {
	return AlertMail{RuleName: "Test Alert", Message: "This is a test notification from Monitor. If you received this, your notification channel is configured correctly.", At: at, Test: true}
}

// brand is the appleby.cloud family look, shared by every Monitor email.
var brand = map[string]any{
	"brand_color":            "#2563eb",
	"button_text_color":      "#ffffff",
	"link_color":             "#2563eb",
	"dark_brand_color":       "#60a5fa",
	"dark_button_text_color": "#0b1220",
	"dark_link_color":        "#60a5fa",
	"logo_url":               "https://courier.appleby.cloud/email/monitor.png",
	"logo_width":             48,
	"logo_height":            48,
	"logo_alt":               "Monitor",
	"company_name":           "Monitor",
}

// webURL is monitor-web's origin, always https.
func webURL() string {
	u := strings.TrimRight(strings.TrimSpace(env.WebBaseURL), "/")
	if !strings.HasPrefix(u, "https://") {
		return "https://monitor.appleby.cloud"
	}
	return u
}

// conditionWords spells a rule condition for people.
var conditionWords = map[string]string{
	"gt": "above", "gte": "at or above", "lt": "below", "lte": "at or below", "eq": "equal to", "neq": "not equal to",
	">": "above", ">=": "at or above", "<": "below", "<=": "at or below", "==": "equal to", "!=": "not equal to",
}

// num formats a value without trailing zeros.
func num(v float64) string {
	return strconv.FormatFloat(v, 'f', -1, 64)
}

// duration formats seconds as the largest whole unit.
func duration(s uint32) string {
	switch {
	case s == 0:
		return ""
	case s%3600 == 0:
		return fmt.Sprintf("%d h", s/3600)
	case s%60 == 0:
		return fmt.Sprintf("%d min", s/60)
	}
	return fmt.Sprintf("%d s", s)
}

// Subject is the mail's subject line.
func (a AlertMail) Subject() string {
	switch {
	case a.Test:
		return "[Monitor] Test alert"
	case a.Status == "resolved":
		return "[Monitor] Resolved: " + a.RuleName
	}
	return "[Monitor] Alert: " + a.RuleName
}

// metricText is "count of events", "avg of duration_ms" and so on.
func (a AlertMail) metricText() string {
	if a.Metric == "" {
		return ""
	}
	if a.Field == "" {
		return a.Metric + " of events"
	}
	return a.Metric + " of " + a.Field
}

// tone is the generic template's status colour and pill text: a firing P0 or
// P1 alert is red, any other firing alert amber, a resolved one green, the
// channel test blue.
func (a AlertMail) tone() (status, label string) {
	switch {
	case a.Test:
		return "info", "Test"
	case a.Status == "resolved":
		return "success", "Resolved"
	case a.Priority == "P2" || a.Priority == "P3":
		return "warning", "Firing"
	}
	return "error", "Firing"
}

// Data is the `generic` template data. body is raw HTML in the template, so
// its values are escaped here; facts are text the template escapes.
func (a AlertMail) Data() map[string]any {
	d := make(map[string]any, len(brand)+14)
	for k, v := range brand {
		d[k] = v
	}
	base := webURL()
	zone := url.PathEscape(env.ZoneSlug)
	d["logo_href"] = base
	d["subject"] = a.Subject()
	d["hide_unsubscribe"] = true
	d["footer_text"] = `You get this because a Monitor notification channel sends to this address. <a href="` + base + "/" + zone + `/notifications" style="color:inherit;text-decoration:underline">Manage notification channels</a>.`
	d["status"], d["status_label"] = a.tone()

	if a.Test {
		d["title"] = "Your alert channel works"
		d["preheader"] = "Alerts sent to this channel will reach this address."
		d["body"] = "<p>This is a test from Monitor. If you can read it, this email channel is set up correctly and alerts routed to it will arrive here.</p>"
		d["facts"] = facts([][2]string{{"Zone", env.ZoneSlug}, {"Sent", when(a.At)}})
		d["action_button_url"] = base + "/" + zone + "/notifications"
		d["action_button_text"] = "Open notification channels"
		return d
	}

	name := html.EscapeString(a.RuleName)
	var details [][2]string
	if a.Service != "" {
		details = append(details, [2]string{"Service", a.Service})
	}
	if m := a.metricText(); m != "" {
		details = append(details, [2]string{"Metric", m})
	}
	details = append(details, [2]string{"Value", num(a.Value)})
	if a.Condition != "" {
		cond := conditionWords[a.Condition]
		if cond == "" {
			cond = a.Condition
		}
		details = append(details, [2]string{"Threshold", cond + " " + num(a.Threshold)})
	}
	if w := duration(a.WindowSecs); w != "" {
		details = append(details, [2]string{"Window", w})
	}
	if f := duration(a.ForSecs); f != "" {
		details = append(details, [2]string{"For", f})
	}
	if a.Priority != "" {
		details = append(details, [2]string{"Priority", a.Priority})
	}
	if a.Env != "" {
		details = append(details, [2]string{"Environment", a.Env})
	}
	details = append(details, [2]string{"Zone", env.ZoneSlug})
	if !a.At.IsZero() {
		label := "Fired"
		if a.Status == "resolved" {
			label = "Resolved"
		}
		details = append(details, [2]string{label, when(a.At)})
	}

	if a.Status == "resolved" {
		d["title"] = a.RuleName + " resolved"
		d["preheader"] = "Back to " + num(a.Value) + ", within its threshold."
		d["body"] = "<p>The alert <strong>" + name + "</strong> has resolved: its value is back within the threshold.</p>"
	} else {
		d["title"] = a.RuleName + " is firing"
		if a.Condition != "" {
			d["preheader"] = "Value " + num(a.Value) + ", threshold " + num(a.Threshold) + "."
		} else {
			d["preheader"] = "Value " + num(a.Value) + "."
		}
		d["body"] = "<p>The alert <strong>" + name + "</strong> crossed its threshold. Monitor emails again when it resolves.</p>"
	}
	d["facts"] = facts(details)

	alerts := base + "/" + zone + "/alerts"
	if a.RuleID != "" {
		d["action_button_url"] = alerts + "?tab=history&rule=" + url.QueryEscape(a.RuleID)
		d["secondary_button_url"] = alerts + "?q=" + url.QueryEscape(a.RuleName)
		d["secondary_button_text"] = "View alert rule"
	} else {
		d["action_button_url"] = alerts
	}
	d["action_button_text"] = "Open in Monitor"
	return d
}

// facts is the generic template's facts panel: [{label, value}], plain text.
func facts(fs [][2]string) []map[string]any {
	out := make([]map[string]any, 0, len(fs))
	for _, f := range fs {
		out = append(out, map[string]any{"label": f[0], "value": f[1]})
	}
	return out
}

// when formats a time for a fact.
func when(t time.Time) string {
	return t.UTC().Format("Jan 2, 2006 15:04 UTC")
}
