package alerts

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/smtp"
	"strings"
	"sync"
	"testing"

	courier "github.com/aidenappl/courier-go"
	"github.com/aidenappl/monitor-core/env"
	"github.com/aidenappl/monitor-core/structs"
)

// mailFakes records SMTP sends and runs a fake Courier answering courierStatus
// with courierBody.
type mailFakes struct {
	mu        sync.Mutex
	smtpSends []string // recipients joined
	smtpErr   error
	courier   []map[string]any
	courierN  int
	headers   []http.Header
}

func setupMail(t *testing.T, provider string, courierStatus int, courierBody string) *mailFakes {
	t.Helper()
	f := &mailFakes{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		f.mu.Lock()
		f.courier = append(f.courier, body)
		f.headers = append(f.headers, r.Header.Clone())
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "req-9")
		w.WriteHeader(courierStatus)
		_, _ = io.WriteString(w, courierBody)
	}))
	t.Cleanup(srv.Close)

	saved := struct {
		host, port, user, pass, from, provider, key, url, cfrom string
		send                                                    func(string, smtp.Auth, string, []string, []byte) error
		nc                                                      func() *courier.Client
	}{env.SMTPHost, env.SMTPPort, env.SMTPUsername, env.SMTPPassword, env.SMTPFrom, env.MailProvider, env.CourierKey, env.CourierURL, env.CourierFrom, smtpSendMail, newCourier}
	t.Cleanup(func() {
		env.SMTPHost, env.SMTPPort, env.SMTPUsername, env.SMTPPassword, env.SMTPFrom = saved.host, saved.port, saved.user, saved.pass, saved.from
		env.MailProvider, env.CourierKey, env.CourierURL, env.CourierFrom = saved.provider, saved.key, saved.url, saved.cfrom
		smtpSendMail, newCourier = saved.send, saved.nc
	})

	env.SMTPHost, env.SMTPPort, env.SMTPUsername, env.SMTPPassword, env.SMTPFrom = "smtp.example.test", "587", "u", "p", "alerts@appleby.cloud"
	env.MailProvider, env.CourierKey, env.CourierURL, env.CourierFrom = provider, "crr_live_"+strings.Repeat("0", 32), srv.URL, "alerts@appleby.cloud"
	smtpSendMail = func(addr string, _ smtp.Auth, from string, to []string, msg []byte) error {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.smtpSends = append(f.smtpSends, addr+" "+strings.Join(to, ","))
		return f.smtpErr
	}
	newCourier = func() *courier.Client {
		return courier.New(env.CourierKey, courier.WithBaseURL(env.CourierURL), courier.WithMaxRetries(0))
	}
	return f
}

const courierOK = `{"batch_id":"b1","messages":[{"id":"m1","to":"a@example.com","status":"queued"},{"id":"m2","to":"b@example.com","status":"shadowed"}]}`

func emailChannel(config string) *structs.NotificationChannel {
	return &structs.NotificationChannel{ID: "ch1", Type: "email", Config: config}
}

func TestMailProviderSwitch(t *testing.T) {
	serverWide := `{"to":"a@example.com, b@example.com"}`
	ownSMTP := `{"to":"a@example.com","smtp_host":"mail.own.test","smtp_username":"me"}`
	cases := []struct {
		name        string
		provider    string
		config      string
		wantSMTP    int
		wantCourier int
	}{
		{"smtp: server-wide channel over MON_SMTP", env.MailSMTP, serverWide, 1, 0},
		{"courier: server-wide channel through Courier only", env.MailCourier, serverWide, 0, 1},
		{"both: SMTP delivers and Courier captures", env.MailBoth, serverWide, 1, 1},
		{"courier: a channel's own SMTP server is never moved", env.MailCourier, ownSMTP, 1, 0},
		{"both: a channel's own SMTP server is never shadowed", env.MailBoth, ownSMTP, 1, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := setupMail(t, tc.provider, 202, courierOK)
			if err := NewNotifier().Send(emailChannel(tc.config), "CPU high", "cpu at 97%", 97); err != nil {
				t.Fatalf("Send: %v", err)
			}
			if len(f.smtpSends) != tc.wantSMTP || len(f.courier) != tc.wantCourier {
				t.Fatalf("smtp %v, courier %d; want %d and %d", f.smtpSends, len(f.courier), tc.wantSMTP, tc.wantCourier)
			}
			if tc.wantCourier == 0 {
				return
			}
			b := f.courier[0]
			if b["from"] != "alerts@appleby.cloud" || b["from_name"] != "Monitor" || b["template"] != "generic" || b["subject"] != nil || b["html"] != nil {
				t.Errorf("courier body %v", b)
			}
			if to := b["to"].([]any); len(to) != 2 || to[1].(map[string]any)["email"] != "b@example.com" {
				t.Errorf("to %v", b["to"])
			}
			data := b["data"].(map[string]any)
			if data["subject"] != "[Monitor] Alert: CPU high" || data["title"] != "CPU high is firing" || f.headers[0].Get("Idempotency-Key") == "" {
				t.Errorf("data or idempotency key missing: %v", data)
			}
			if f.headers[0].Get("Authorization") != "Bearer "+env.CourierKey {
				t.Error("key not sent")
			}
		})
	}
}

func TestMailBothCourierFailureNeverFailsTheAlert(t *testing.T) {
	f := setupMail(t, env.MailBoth, 503, `{"error":{"code":"unavailable","message":"down"}}`)
	if err := NewNotifier().Send(emailChannel(`{"to":"a@example.com"}`), "x", "y", 1); err != nil {
		t.Fatalf("both with Courier down: %v", err)
	}
	if len(f.smtpSends) != 1 {
		t.Fatal("SMTP not sent")
	}
	// And SMTP's failure is the alert's failure, Courier's capture or not.
	f = setupMail(t, env.MailBoth, 202, courierOK)
	f.smtpErr = errors.New("535 auth failed")
	if err := NewNotifier().Send(emailChannel(`{"to":"a@example.com"}`), "x", "y", 1); err == nil || len(f.courier) != 1 {
		t.Fatalf("err %v, courier %d", err, len(f.courier))
	}
}

func TestCourierErrors(t *testing.T) {
	cases := []struct {
		name      string
		status    int
		body      string
		stage     string
		is        error
		noAddress bool
	}{
		{"every recipient suppressed is final, its own stage", 422,
			`{"error":{"code":"suppressed","message":"a@example.com is suppressed (bounce): nothing was sent","suppressed":[{"email":"a@example.com","reason":"bounce"}],"batch_id":"b"}}`,
			"suppressed", courier.ErrSuppressed, true},
		{"rate limited (after the client's retries)", 429, `{"error":{"code":"rate_limited","message":"slow down"}}`, "courier", courier.ErrRateLimited, false},
		{"bad key", 401, `{"error":{"code":"invalid_key","message":"invalid key"}}`, "courier", courier.ErrUnauthorized, false},
		{"from not granted", 422, `{"error":{"code":"domain_not_granted","message":"x"}}`, "courier", courier.ErrValidation, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			setupMail(t, env.MailCourier, tc.status, tc.body)
			err := NewNotifier().Send(emailChannel(`{"to":"a@example.com"}`), "x", "y", 1)
			var ne *NotifyError
			if !errors.As(err, &ne) || ne.Stage != tc.stage || !errors.Is(err, tc.is) {
				t.Fatalf("err %#v", err)
			}
			if !strings.Contains(err.Error(), "req-9") {
				t.Errorf("request id missing: %v", err)
			}
			if tc.noAddress && strings.Contains(err.Error(), "a@example.com") {
				t.Errorf("address in error: %v", err)
			}
			if r := DeliveryReason("email", err); strings.Contains(r, "a@example.com") ||
				(tc.stage == "suppressed") != strings.Contains(r, "suppressed in Courier") {
				t.Errorf("DeliveryReason %q", r)
			}
		})
	}
}

func TestCourierRetriesThroughTheClient(t *testing.T) {
	setupMail(t, env.MailCourier, 202, courierOK)
	var mu sync.Mutex
	var keys []string
	n := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		n++
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		first := n == 1
		mu.Unlock()
		if first {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(202)
		_, _ = io.WriteString(w, courierOK)
	}))
	defer srv.Close()
	env.CourierURL = srv.URL
	newCourier = func() *courier.Client { return courier.New(env.CourierKey, courier.WithBaseURL(env.CourierURL)) }
	if err := NewNotifier().Send(emailChannel(`{"to":"a@example.com"}`), "x", "y", 1); err != nil {
		t.Fatal(err)
	}
	if n != 2 || keys[0] == "" || keys[0] != keys[1] {
		t.Fatalf("%d attempts, keys %v", n, keys)
	}
}

func TestCourierWithoutKey(t *testing.T) {
	f := setupMail(t, env.MailCourier, 202, courierOK)
	env.CourierKey = ""
	err := NewNotifier().Send(emailChannel(`{"to":"a@example.com"}`), "x", "y", 1)
	if err == nil || len(f.courier) != 0 || !strings.Contains(err.Error(), "MONITOR_COURIER_KEY") {
		t.Fatalf("err %v, courier %d", err, len(f.courier))
	}
}

func TestEmailChannelCheckUnderCourier(t *testing.T) {
	setupMail(t, env.MailCourier, 202, courierOK)
	env.SMTPHost = ""
	ch := emailChannel(`{"to":"a@example.com"}`)
	if err := ValidateChannelConfig(ch); err != nil {
		t.Errorf("courier, no SMTP anywhere: %v", err)
	}
	env.MailProvider = env.MailSMTP
	if err := ValidateChannelConfig(ch); err == nil {
		t.Error("smtp with no SMTP anywhere passed")
	}
}
