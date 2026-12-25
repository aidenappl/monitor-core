package alerts

import (
	"errors"
	"net"
	"net/textproto"
	"testing"

	"github.com/aidenappl/monitor-core/env"
)

// TestSMTPFallsBackToCourier pins MAIL_FALLBACK=courier: a TEMPORARY SMTP
// failure (the 20-21 Dec 2026 DNS and Gmail 451 failures) sends the same mail
// through Courier; a permanent one, or no fallback, does not.
func TestSMTPFallsBackToCourier(t *testing.T) {
	saved := env.MailFallback
	t.Cleanup(func() { env.MailFallback = saved })

	dns := &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "server misbehaving", Name: "smtp.gmail.com", IsTemporary: true}}
	cases := []struct {
		name          string
		fallback      string
		courierStatus int
		smtpErr       error
		wantCourier   int
		wantErr       bool
	}{
		{"DNS failure falls back", env.MailFallbackCourier, 202, dns, 1, false},
		{"SMTP 451 falls back", env.MailFallbackCourier, 202, &textproto.Error{Code: 451, Msg: "try later"}, 1, false},
		{"SMTP 550 does not fall back", env.MailFallbackCourier, 202, &textproto.Error{Code: 550, Msg: "no"}, 0, true},
		{"no fallback configured", env.MailFallbackNone, 202, dns, 0, true},
		{"SMTP success never touches Courier", env.MailFallbackCourier, 202, nil, 0, false},
		{"Courier failing too keeps the SMTP error", env.MailFallbackCourier, 503, dns, 1, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := courierOK
			if tc.courierStatus >= 400 {
				body = `{"error":{"code":"unavailable","message":"down"}}`
			}
			f := setupMail(t, env.MailSMTP, tc.courierStatus, body)
			f.smtpErr = tc.smtpErr
			env.MailFallback = tc.fallback

			err := NewNotifier().Send(emailChannel(`{"to":"a@example.com"}`), "CPU high", "cpu at 97%", 97)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if len(f.smtpSends) != 1 || len(f.courier) != tc.wantCourier {
				t.Fatalf("smtp %v, courier %d; want 1 and %d", f.smtpSends, len(f.courier), tc.wantCourier)
			}
			if tc.wantErr && tc.smtpErr != nil {
				var tp *textproto.Error
				var dnsErr *net.DNSError
				if !errors.As(err, &tp) && !errors.As(err, &dnsErr) {
					t.Errorf("the returned error must be SMTP's, so retry classification follows it: %v", err)
				}
			}
		})
	}
}

// TestCourierOutageIsTransient: Courier's 429/5xx survive the sentinel
// reduction as Retryable, so the outbox retries a Courier outage.
func TestCourierOutageIsTransient(t *testing.T) {
	for _, tc := range []struct {
		status int
		want   bool
	}{{503, true}, {429, true}, {422, false}} {
		setupMail(t, env.MailCourier, tc.status, `{"error":{"code":"x","message":"y"}}`)
		err := NewNotifier().Send(emailChannel(`{"to":"a@example.com"}`), "CPU high", "cpu at 97%", 97)
		if err == nil {
			t.Fatalf("status %d: want an error", tc.status)
		}
		if got := IsTransient(err); got != tc.want {
			t.Errorf("status %d: IsTransient = %v, want %v (%v)", tc.status, got, tc.want, err)
		}
	}
}
