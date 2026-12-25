package alerts

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"strings"
	"time"

	courier "github.com/aidenappl/courier-go"
	"github.com/aidenappl/monitor-core/env"
	"github.com/aidenappl/monitor-core/structs"
	"github.com/aidenappl/monitor-core/telemetry"
)

// NotifyError is a failed delivery, described WITHOUT the channel's destination.
//
// A channel's config is its credential — a Slack or webhook URL whose path is
// the secret, a PagerDuty routing key — and net/http puts the full request URL
// into every transport error it returns ("Post \"https://hooks.slack.com/…\":
// dial tcp: …"). So the transport error is unwrapped from its *url.Error before
// it is kept, and what reaches Monitor, a log line or a client is the channel
// type, the stage that failed and the destination's status code.
type NotifyError struct {
	ChannelType string
	Stage       string // config | request | response | send
	StatusCode  int    // the destination's HTTP status; 0 when it never answered
	// Retryable marks a refusal the sender knows to be temporary when the
	// error chain alone cannot say so (Courier's 429/5xx are reduced to a
	// sentinel to keep its message out). IsTransient reads it.
	Retryable bool
	Err       error
}

func (e *NotifyError) Error() string {
	if e.StatusCode != 0 {
		return fmt.Sprintf("%s returned status %d", e.ChannelType, e.StatusCode)
	}
	return e.Err.Error()
}

func (e *NotifyError) Unwrap() error { return e.Err }

// TelemetryFields is the dependency detail on the alert.notify.failed event.
func (e *NotifyError) TelemetryFields() map[string]any {
	fields := map[string]any{
		"dependency": "notification_" + e.ChannelType,
		"stage":      e.Stage,
	}
	if e.StatusCode != 0 {
		fields["status_code"] = e.StatusCode
	}
	var netErr net.Error
	if errors.As(e.Err, &netErr) && netErr.Timeout() {
		fields["timed_out"] = true
	}
	return fields
}

func notifyError(channelType, stage string, err error) error {
	return &NotifyError{ChannelType: channelType, Stage: stage, Err: err}
}

// withoutURL drops the request URL net/http wraps a transport error in, keeping
// the cause.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return fmt.Errorf("%s failed: %w", urlErr.Op, urlErr.Err)
	}
	return err
}

// Notifier dispatches notifications to different channel types
type Notifier struct {
	client *http.Client
}

// NewNotifier creates a new notifier
func NewNotifier() *Notifier {
	return &Notifier{
		client: &http.Client{Timeout: 10 * time.Second},
	}
}

// Send dispatches a notification to the appropriate channel type
func (n *Notifier) Send(channel *structs.NotificationChannel, alertName, message string, value float64) error {
	switch channel.Type {
	case "webhook":
		return n.sendWebhook(channel, alertName, message, value)
	case "slack":
		return n.sendSlack(channel, alertName, message, value)
	case "email":
		return n.sendEmail(channel, AlertMail{RuleName: alertName, Message: message, Value: value, Status: statusOf(message), At: time.Now()})
	case "pagerduty":
		return n.sendPagerDuty(channel, alertName, message, value, "trigger")
	default:
		return fmt.Errorf("unsupported channel type: %s", channel.Type)
	}
}

// statusOf reads firing or resolved from an evaluator message, for callers
// that pass no AlertMail.
func statusOf(message string) string {
	if strings.Contains(message, "resolved") {
		return "resolved"
	}
	return "firing"
}

// SendAlert dispatches a routed alert. An email channel gets the whole
// AlertMail; every other channel gets what Send and SendResolved always did.
func (n *Notifier) SendAlert(channel *structs.NotificationChannel, a AlertMail) error {
	if channel.Type == "email" {
		return n.sendEmail(channel, a)
	}
	if a.Status == "resolved" {
		return n.SendResolved(channel, a.RuleName, a.Message, a.Value)
	}
	return n.Send(channel, a.RuleName, a.Message, a.Value)
}

// SendResolved dispatches a resolved notification (relevant for PagerDuty auto-resolve)
func (n *Notifier) SendResolved(channel *structs.NotificationChannel, alertName, message string, value float64) error {
	switch channel.Type {
	case "pagerduty":
		return n.sendPagerDuty(channel, alertName, message, value, "resolve")
	default:
		return n.Send(channel, alertName, message, value)
	}
}

// SendTest sends a test notification to verify channel configuration
func (n *Notifier) SendTest(channel *structs.NotificationChannel) error {
	testAlert := "Test Alert"
	testMessage := "This is a test notification from Monitor. If you received this, your notification channel is configured correctly."
	testValue := 0.0

	switch channel.Type {
	case "pagerduty":
		return n.sendPagerDuty(channel, testAlert, testMessage, testValue, "trigger")
	case "email":
		return n.sendEmail(channel, testAlertMail(time.Now()))
	default:
		return n.Send(channel, testAlert, testMessage, testValue)
	}
}

func (n *Notifier) sendWebhook(channel *structs.NotificationChannel, alertName, message string, value float64) error {
	var config struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal([]byte(channel.Config), &config); err != nil {
		return notifyError("webhook", "config", fmt.Errorf("invalid webhook config: %w", err))
	}
	if config.URL == "" {
		return notifyError("webhook", "config", fmt.Errorf("webhook url is required"))
	}

	payload := map[string]interface{}{
		"alert":     alertName,
		"message":   message,
		"value":     value,
		"timestamp": time.Now().UTC().Format(time.RFC3339),
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal webhook payload: %w", err)
	}

	resp, err := n.client.Post(config.URL, "application/json", bytes.NewReader(body))
	if err != nil {
		return notifyError("webhook", "request", fmt.Errorf("webhook request failed: %w", withoutURL(err)))
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return &NotifyError{ChannelType: "webhook", Stage: "response", StatusCode: resp.StatusCode, Err: fmt.Errorf("webhook returned status %d", resp.StatusCode)}
	}

	return nil
}

func (n *Notifier) sendSlack(channel *structs.NotificationChannel, alertName, message string, value float64) error {
	var config struct {
		WebhookURL string `json:"webhook_url"`
	}
	if err := json.Unmarshal([]byte(channel.Config), &config); err != nil {
		return notifyError("slack", "config", fmt.Errorf("invalid slack config: %w", err))
	}
	if config.WebhookURL == "" {
		return notifyError("slack", "config", fmt.Errorf("slack webhook_url is required"))
	}

	payload := map[string]interface{}{
		"blocks": []map[string]interface{}{
			{
				"type": "header",
				"text": map[string]string{
					"type": "plain_text",
					"text": fmt.Sprintf("Alert: %s", alertName),
				},
			},
			{
				"type": "section",
				"text": map[string]string{
					"type": "mrkdwn",
					"text": message,
				},
			},
			{
				"type": "context",
				"elements": []map[string]string{
					{
						"type": "mrkdwn",
						"text": fmt.Sprintf("Value: `%.2f` | %s", value, time.Now().UTC().Format(time.RFC3339)),
					},
				},
			},
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal slack payload: %w", err)
	}

	resp, err := n.client.Post(config.WebhookURL, "application/json", bytes.NewReader(body))
	if err != nil {
		return notifyError("slack", "request", fmt.Errorf("slack request failed: %w", withoutURL(err)))
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return &NotifyError{ChannelType: "slack", Stage: "response", StatusCode: resp.StatusCode, Err: fmt.Errorf("slack returned status %d", resp.StatusCode)}
	}

	return nil
}

type emailConfig struct {
	SMTPHost     string `json:"smtp_host"`
	SMTPPort     string `json:"smtp_port"`
	SMTPUsername string `json:"smtp_username"`
	SMTPPassword string `json:"smtp_password"`
	FromEmail    string `json:"from_email"`
	FromName     string `json:"from_name"`
	To           string `json:"to"`
}

// withServerSMTP fills a channel that names no SMTP server of its own from the
// server-wide MON_SMTP_* settings, so a channel can be just {"to": "..."}.
// A channel that sets smtp_host keeps all of its own settings: the two are
// never mixed, or a channel's username would be sent to the server's host.
func withServerSMTP(c emailConfig) emailConfig {
	if c.SMTPHost != "" || env.SMTPHost == "" {
		return c
	}
	c.SMTPHost = env.SMTPHost
	c.SMTPPort = env.SMTPPort
	c.SMTPUsername = env.SMTPUsername
	c.SMTPPassword = env.SMTPPassword
	if c.FromEmail == "" {
		c.FromEmail = env.SMTPFrom
	}
	return c
}

func (n *Notifier) sendEmail(channel *structs.NotificationChannel, a AlertMail) error {
	var config emailConfig
	if err := json.Unmarshal([]byte(channel.Config), &config); err != nil {
		return notifyError("email", "config", fmt.Errorf("invalid email config: %w", err))
	}
	// A channel naming its own SMTP server always uses it: MAIL_PROVIDER only
	// moves the server-wide mail (channels that are just {"to": ...}).
	provider := env.MailSMTP
	if config.SMTPHost == "" {
		provider = env.MailProvider
	}
	config = withServerSMTP(config)
	if strings.TrimSpace(config.To) == "" {
		return notifyError("email", "config", fmt.Errorf("to is required for email channels"))
	}

	m := alertMail{
		subject:    fmt.Sprintf("[Monitor] Alert: %s", a.RuleName),
		html:       renderAlertEmail(a.RuleName, a.Message, a.Value),
		data:       a.Data(),
		recipients: splitRecipients(config.To),
		channelID:  channel.ID,
	}
	switch provider {
	case env.MailCourier:
		return n.sendCourier(config, m)
	case env.MailSMTP:
		return n.sendSMTPWithFallback(config, m)
	case env.MailBoth:
		// SMTP delivers and decides the outcome; Courier captures the same
		// mail in shadow mode, and its failure is only reported.
		err := n.sendSMTP(config, m)
		if cerr := n.sendCourier(config, m); cerr != nil {
			telemetry.WarnErr(context.Background(), "mail.courier_shadow.failed", cerr, map[string]any{
				"channel_id": channel.ID,
				"reason":     "courier_refused_or_unreachable",
				"outcome":    "the SMTP send stands; this mail is missing from Courier's shadow capture",
			})
		}
		return err
	default:
		return n.sendSMTP(config, m)
	}
}

// sendSMTPWithFallback is server-wide SMTP mail under MAIL_PROVIDER=smtp. When
// the SMTP send fails TEMPORARILY (the 20-21 Dec 2026 failures: Docker's
// resolver answering "server misbehaving" for smtp.gmail.com, and a Gmail 451)
// and MAIL_FALLBACK=courier, the same mail goes through Courier's HTTP API
// instead, which depends on neither Gmail nor SMTP. A permanent SMTP refusal
// (5xx, bad credentials) does not fall back: it is a configuration fault that
// should surface, not be papered over. When Courier fails too, the SMTP error
// is what is returned — it is the primary path and decides whether to retry.
func (n *Notifier) sendSMTPWithFallback(config emailConfig, m alertMail) error {
	err := n.sendSMTP(config, m)
	if err == nil || env.MailFallback != env.MailFallbackCourier || env.CourierKey == "" || !IsTransient(err) {
		return err
	}
	cerr := n.sendCourier(config, m)
	if cerr != nil {
		telemetry.WarnErr(context.Background(), "mail.fallback.failed", cerr, map[string]any{
			"channel_id": m.channelID,
			"primary":    "smtp",
			"fallback":   "courier",
			"outcome":    "neither SMTP nor Courier took the mail; the send is retried",
		})
		return err
	}
	telemetry.WarnCoalesced(context.Background(), "mail.fallback.used:"+m.channelID, "mail.fallback.used", err, map[string]any{
		"channel_id": m.channelID,
		"primary":    "smtp",
		"fallback":   "courier",
		"reason":     "smtp_temporary_failure",
		"outcome":    "the alert mail was sent through Courier instead of SMTP",
	})
	return nil
}

// alertMail is one alert email, whichever way it is sent.
type alertMail struct {
	subject    string         // SMTP's subject; Courier's is in data
	html       string         // SMTP's body, rendered locally
	data       map[string]any // Courier's `generic` template data
	recipients []string
	channelID  string
}

func splitRecipients(to string) []string {
	var out []string
	for _, r := range strings.Split(to, ",") {
		if r = strings.TrimSpace(r); r != "" {
			out = append(out, r)
		}
	}
	return out
}

// sendSMTP is the original path: one message to all recipients over SMTP, the
// channel's server or MON_SMTP_* (kept selectable for the 30-day fallback).
func (n *Notifier) sendSMTP(config emailConfig, m alertMail) error {
	if config.SMTPHost == "" {
		return notifyError("email", "config", fmt.Errorf("smtp_host and to are required for email channels (set them on the channel, or MON_SMTP_* on the server)"))
	}
	if config.SMTPPort == "" {
		config.SMTPPort = "587"
	}
	if config.FromEmail == "" {
		config.FromEmail = config.SMTPUsername
	}

	from := config.FromEmail
	if config.FromName != "" {
		from = fmt.Sprintf("%s <%s>", config.FromName, config.FromEmail)
	}

	msg := fmt.Sprintf("From: %s\r\nTo: %s\r\nSubject: %s\r\nMIME-Version: 1.0\r\nContent-Type: text/html; charset=UTF-8\r\n\r\n%s",
		from,
		strings.Join(m.recipients, ", "),
		m.subject,
		m.html,
	)

	addr := config.SMTPHost + ":" + config.SMTPPort
	var auth smtp.Auth
	if config.SMTPUsername != "" {
		auth = smtp.PlainAuth("", config.SMTPUsername, config.SMTPPassword, config.SMTPHost)
	}

	// An SMTP refusal can quote a recipient address; telemetry scrubs addresses
	// out of the error text before it ships (telemetry.scrubFreeText).
	if err := smtpSendMail(addr, auth, config.FromEmail, m.recipients, []byte(msg)); err != nil {
		return notifyError("email", "send", fmt.Errorf("email send failed: %w", err))
	}

	return nil
}

// smtpSendMail sends one SMTP message; tests replace it.
var smtpSendMail = sendMailWithTimeout

// SMTP_DIAL_TIMEOUT bounds connecting to the SMTP server (DNS included) and
// SMTP_SEND_TIMEOUT the whole conversation. smtp.SendMail has neither: a
// server that accepted the connection and went quiet held the send goroutine
// — and now the outbox row's lease — forever.
const (
	SMTP_DIAL_TIMEOUT = 10 * time.Second
	SMTP_SEND_TIMEOUT = 30 * time.Second
)

// sendMailWithTimeout is smtp.SendMail (STARTTLS when offered, AUTH when a
// credential is given) with a dial timeout and a deadline on the connection.
func sendMailWithTimeout(addr string, a smtp.Auth, from string, to []string, msg []byte) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	conn, err := net.DialTimeout("tcp", addr, SMTP_DIAL_TIMEOUT)
	if err != nil {
		return err
	}
	if err := conn.SetDeadline(time.Now().Add(SMTP_SEND_TIMEOUT)); err != nil {
		conn.Close()
		return err
	}
	c, err := smtp.NewClient(conn, host)
	if err != nil {
		conn.Close()
		return err
	}
	defer c.Close()
	if ok, _ := c.Extension("STARTTLS"); ok {
		if err := c.StartTLS(&tls.Config{ServerName: host}); err != nil {
			return err
		}
	}
	if a != nil {
		if ok, _ := c.Extension("AUTH"); !ok {
			return errors.New("smtp: server doesn't support AUTH")
		}
		if err := c.Auth(a); err != nil {
			return err
		}
	}
	if err := c.Mail(from); err != nil {
		return err
	}
	for _, addr := range to {
		if err := c.Rcpt(addr); err != nil {
			return err
		}
	}
	w, err := c.Data()
	if err != nil {
		return err
	}
	if _, err := w.Write(msg); err != nil {
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return c.Quit()
}

// courierTimeout bounds one Courier send, retries included.
const courierTimeout = 30 * time.Second

// newCourier is the Courier client; tests replace it.
var newCourier = func() *courier.Client {
	return courier.New(env.CourierKey, courier.WithBaseURL(env.CourierURL), courier.WithTimeout(10*time.Second))
}

// sendCourier submits the mail to Courier (courier-go), one message per
// recipient, from MON_COURIER_FROM (on a domain the Courier app is granted;
// the channel's own from_email is an SMTP setting and is not used). 429 and
// 5xx are retried inside the client with the same Idempotency-Key, so a retry
// never sends twice.
func (n *Notifier) sendCourier(config emailConfig, m alertMail) error {
	if env.CourierKey == "" {
		return notifyError("email", "courier", fmt.Errorf("MAIL_PROVIDER=%s but MONITOR_COURIER_KEY is not set", env.MailProvider))
	}
	fromName := config.FromName
	if fromName == "" {
		fromName = "Monitor"
	}
	ctx, cancel := context.WithTimeout(context.Background(), courierTimeout)
	defer cancel()
	res, err := newCourier().Send(ctx, courier.Message{
		From:     env.CourierFrom,
		FromName: fromName,
		To:       courier.To(m.recipients...),
		Template: "generic",
		Data:     m.data,
		Tags:     []string{"monitor-alert"},
		Metadata: map[string]any{"channel_id": m.channelID},
	})
	if err != nil {
		return courierError(err)
	}
	// Some recipients suppressed (a bounce, a complaint, an unsubscribe): the
	// rest were sent, so this is not a failure, only worth knowing.
	for _, sm := range res.Messages {
		if sm.Status == courier.StatusSuppressed || sm.Status == courier.StatusRejected {
			telemetry.Warn(context.Background(), "mail.courier_recipient_skipped", map[string]any{
				"channel_id": m.channelID,
				"status":     sm.Status,
				"reason":     sm.Reason,
				"outcome":    "this recipient did not get the alert; the others did",
			})
		}
	}
	return nil
}

// courierError maps a Courier refusal to a NotifyError. The code and request
// id are kept, never the message: it can quote recipient addresses.
// Suppressed (every recipient) is final: retrying can't deliver it, so it is
// its own stage, telling the operator to look at the suppression list rather
// than at Courier's health. 429 and 5xx reach here only after the client's
// own retries.
func courierError(err error) error {
	var ce *courier.Error
	if !errors.As(err, &ce) {
		return notifyError("email", "courier", fmt.Errorf("courier unreachable: %w", withoutURL(err)))
	}
	stage := "courier"
	if errors.Is(err, courier.ErrSuppressed) {
		stage = "suppressed"
	}
	retryable := ce.Status == http.StatusTooManyRequests || ce.Status >= 500
	return &NotifyError{ChannelType: "email", Stage: stage, Retryable: retryable, Err: fmt.Errorf("courier refused the mail: %d %s (request %s): %w", ce.Status, ce.Code, ce.RequestID, errSentinel(err))}
}

// errSentinel keeps errors.Is(err, courier.ErrSuppressed) and friends working
// through the NotifyError without carrying the message text.
func errSentinel(err error) error {
	for _, s := range []error{courier.ErrSuppressed, courier.ErrRateLimited, courier.ErrUnauthorized, courier.ErrValidation} {
		if errors.Is(err, s) {
			return s
		}
	}
	return errors.New("courier error")
}

func (n *Notifier) sendPagerDuty(channel *structs.NotificationChannel, alertName, message string, value float64, action string) error {
	var config struct {
		RoutingKey string `json:"routing_key"`
		Severity   string `json:"severity"`
	}
	if err := json.Unmarshal([]byte(channel.Config), &config); err != nil {
		return notifyError("pagerduty", "config", fmt.Errorf("invalid pagerduty config: %w", err))
	}
	if config.RoutingKey == "" {
		return notifyError("pagerduty", "config", fmt.Errorf("pagerduty routing_key is required"))
	}
	if config.Severity == "" {
		config.Severity = "critical"
	}

	payload := map[string]interface{}{
		"routing_key":  config.RoutingKey,
		"event_action": action,
		"dedup_key":    fmt.Sprintf("monitor-alert-%s", alertName),
		"payload": map[string]interface{}{
			"summary":  message,
			"severity": config.Severity,
			"source":   "monitor.appleby.cloud",
			"custom_details": map[string]interface{}{
				"alert_name": alertName,
				"value":      value,
				"timestamp":  time.Now().UTC().Format(time.RFC3339),
			},
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("failed to marshal pagerduty payload: %w", err)
	}

	req, err := http.NewRequest("POST", "https://events.pagerduty.com/v2/enqueue", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create pagerduty request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := n.client.Do(req)
	if err != nil {
		return notifyError("pagerduty", "request", fmt.Errorf("pagerduty request failed: %w", withoutURL(err)))
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return &NotifyError{ChannelType: "pagerduty", Stage: "response", StatusCode: resp.StatusCode, Err: fmt.Errorf("pagerduty returned status %d", resp.StatusCode)}
	}

	return nil
}

func renderAlertEmail(alertName, message string, value float64) string {
	accentColor := "#3b82f6"
	iconEmoji := "ℹ️"
	if strings.Contains(message, "firing") {
		accentColor = "#ef4444"
		iconEmoji = "🔴"
	} else if strings.Contains(message, "resolved") {
		accentColor = "#22c55e"
		iconEmoji = "✅"
	}

	escaped := html.EscapeString(message)
	htmlBody := strings.ReplaceAll(escaped, "\n", "<br>")

	return fmt.Sprintf(`<!DOCTYPE html>
<html>
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
</head>
<body style="margin:0;padding:0;background-color:#111113;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;">
<table width="100%%" cellpadding="0" cellspacing="0" style="background-color:#111113;padding:32px 16px;">
<tr><td align="center">
<table width="560" cellpadding="0" cellspacing="0" style="max-width:560px;width:100%%;">

<!-- Accent bar -->
<tr><td style="background:%s;height:4px;border-radius:8px 8px 0 0;"></td></tr>

<!-- Card -->
<tr><td style="background-color:#1a1a1e;padding:28px 32px;border-radius:0 0 8px 8px;">

<!-- Title -->
<table width="100%%" cellpadding="0" cellspacing="0">
<tr>
<td style="font-size:18px;font-weight:600;color:#e4e4e7;padding-bottom:16px;">
%s&nbsp;&nbsp;%s
</td>
</tr>
</table>

<!-- Body -->
<table width="100%%" cellpadding="0" cellspacing="0">
<tr>
<td style="font-size:14px;line-height:22px;color:#a1a1aa;padding-bottom:8px;">
%s
</td>
</tr>
<tr>
<td style="font-size:13px;color:#71717a;padding-bottom:24px;">
Value: %.2f
</td>
</tr>
</table>

<!-- Divider -->
<table width="100%%" cellpadding="0" cellspacing="0">
<tr><td style="border-top:1px solid #27272a;padding-top:16px;">
<span style="font-size:11px;color:#52525b;">Sent by Monitor &bull; Observability Platform</span>
</td></tr>
</table>

</td></tr>
</table>
</td></tr>
</table>
</body>
</html>`, accentColor, iconEmoji, alertName, htmlBody, value)
}
