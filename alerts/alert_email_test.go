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
			raw := d["body"].(string) + d["footer_text"].(string)
			for _, s := range d["sections"].([]map[string]any) {
				raw += s["body"].(string)
			}
			if strings.Contains(raw, "<script") || strings.Contains(raw, "<img") {
				t.Errorf("unescaped input: %s", raw)
			}
		})
	}
}

func TestAlertMailWording(t *testing.T) {
	m := sampleMails("API errors")
	if got := m["firing"].Data(); got["title"] != "API errors is firing" || got["secondary_button_url"] == nil || !strings.Contains(got["sections"].([]map[string]any)[0]["body"].(string), "above 50") {
		t.Errorf("firing: %v", got)
	}
	if got := m["resolved"].Data(); got["title"] != "API errors resolved" || got["subject"] != "[Monitor] Resolved: API errors" {
		t.Errorf("resolved: %v", got)
	}
	if got := m["test"].Data(); got["subject"] != "[Monitor] Test alert" {
		t.Errorf("test: %v", got)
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
