package alerts

import (
	"strings"
	"testing"
	"time"

	"github.com/aidenappl/monitor-core/env"
	"github.com/aidenappl/monitor-core/structs"
)

const hostile = `<script>alert("x")</script>&<img src=x onerror=1>`

func sampleMails(v string) map[string]AlertMail {
	at := time.Date(2026, 12, 24, 9, 30, 0, 0, time.UTC)
	rule := &structs.AlertRule{ID: "r-" + v, Metric: "count", Field: v, Condition: "gt", Threshold: 50, EvaluationIntervalSecs: 300, ForSeconds: 120}
	fire := &AlertContext{RuleName: v, Priority: v, Service: v, Env: v, Status: "firing", Value: 73, Message: v}
	res := *fire
	res.Status, res.Value = "resolved", 12
	return map[string]AlertMail{
		"firing":   alertMailFor(fire, rule, at),
		"resolved": alertMailFor(&res, rule, at),
		"test":     testAlertMail(at),
		"bare":     {RuleName: v, Message: v, Value: 3, Status: statusOf(v), At: at},
	}
}

func TestAlertMailData(t *testing.T) {
	for name, a := range sampleMails(hostile) {
		t.Run(name, func(t *testing.T) {
			d := a.Data()
			for _, k := range []string{"title", "subject", "preheader", "body", "action_button_url", "action_button_text", "logo_url", "brand_color", "dark_brand_color", "footer_text"} {
				if v, ok := d[k].(string); !ok || v == "" {
					t.Errorf("%s missing", k)
				}
			}
			if d["hide_unsubscribe"] != true {
				t.Error("alert mail must hide unsubscribe")
			}
			for _, k := range []string{"action_button_url", "secondary_button_url", "logo_url", "logo_href"} {
				if v, ok := d[k].(string); ok && !strings.HasPrefix(v, "https://") {
					t.Errorf("%s not https: %s", k, v)
				}
			}
			// body and footer_text are raw HTML in the template; facts are
			// escaped by it.
			raw := d["body"].(string) + d["footer_text"].(string)
			if fs, ok := d["facts"].([]map[string]any); !ok || len(fs) == 0 {
				t.Error("no facts")
			}
			switch d["status"] {
			case "error", "warning", "info", "success":
			default:
				t.Errorf("status %v", d["status"])
			}
			if strings.Contains(raw, "<script") || strings.Contains(raw, "<img") {
				t.Errorf("unescaped input: %s", raw)
			}
		})
	}
}

func TestAlertMailWording(t *testing.T) {
	m := sampleMails("API errors")
	got := m["firing"].Data()
	threshold := false
	for _, f := range got["facts"].([]map[string]any) {
		threshold = threshold || f["label"] == "Threshold" && f["value"] == "above 50"
	}
	if got["title"] != "API errors is firing" || got["secondary_button_url"] == nil || !threshold {
		t.Errorf("firing: %v", got)
	}
	if got := m["resolved"].Data(); got["title"] != "API errors resolved" || got["subject"] != "[Monitor] Resolved: API errors" {
		t.Errorf("resolved: %v", got)
	}
	if got := m["test"].Data(); got["subject"] != "[Monitor] Test alert" {
		t.Errorf("test: %v", got)
	}
	for _, c := range []struct {
		mail          AlertMail
		status, label string
	}{
		{AlertMail{Status: "firing", Priority: "P0"}, "error", "Firing"},
		{AlertMail{Status: "firing", Priority: "P1"}, "error", "Firing"},
		{AlertMail{Status: "firing", Priority: "P2"}, "warning", "Firing"},
		{AlertMail{Status: "firing", Priority: "P3"}, "warning", "Firing"},
		{AlertMail{Status: "firing"}, "error", "Firing"},
		{AlertMail{Status: "resolved", Priority: "P0"}, "success", "Resolved"},
		{AlertMail{Test: true}, "info", "Test"},
	} {
		if s, l := c.mail.tone(); s != c.status || l != c.label {
			t.Errorf("tone %+v: %s %s", c.mail, s, l)
		}
	}
	if statusOf("Alert 'x' has resolved: value 1") != "resolved" || statusOf("Alert 'x' is firing") != "firing" {
		t.Error("statusOf")
	}
	if duration(300) != "5 min" || duration(7200) != "2 h" || duration(45) != "45 s" || duration(0) != "" {
		t.Error("duration")
	}
}

func TestWebURL(t *testing.T) {
	defer func(u string) { env.WebBaseURL = u }(env.WebBaseURL)
	for in, want := range map[string]string{"https://m.example.com/": "https://m.example.com", "http://m.example.com": "https://monitor.appleby.cloud", "": "https://monitor.appleby.cloud"} {
		env.WebBaseURL = in
		if got := webURL(); got != want {
			t.Errorf("%q: %s", in, got)
		}
	}
}
