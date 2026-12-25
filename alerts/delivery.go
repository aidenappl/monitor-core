package alerts

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/textproto"
	"syscall"
	"time"

	"github.com/aidenappl/monitor-core/db"
	"github.com/aidenappl/monitor-core/query"
	"github.com/aidenappl/monitor-core/structs"
	"github.com/aidenappl/monitor-core/telemetry"
	"github.com/google/uuid"
)

// RESILIENT ALERT DELIVERY.
//
// On 20-21 Dec 2026 ten alerts were lost: SMTP to smtp.gmail.com failed with
// "server misbehaving" from Docker's resolver (127.0.0.11) and once with a
// Gmail 451. A send was one attempt on a goroutine, so a DNS blip or a
// temporary refusal was the end of that notification, and a restart lost
// anything in flight. Delivery now has three layers:
//
//  1. In-process retry: a TEMPORARY failure (IsTransient) is retried up to
//     SEND_ATTEMPTS times with a capped exponential backoff.
//  2. A durable outbox (monitor.notification_outbox, migration 140): the row is
//     written BEFORE the first attempt and deleted on success. A notification
//     still failing temporarily is left pending, and RunOutbox re-sends it with
//     a longer capped backoff — across restarts, because a dead sender's lease
//     simply expires.
//  3. A path around Gmail: MAIL_FALLBACK=courier sends server-wide mail through
//     Courier's HTTP API when SMTP fails temporarily (sendSMTPWithFallback).
//
// Delivery is AT LEAST ONCE. A destination that accepted the request and then
// failed to answer is retried and may notify twice; PagerDuty dedupes on
// dedup_key and Courier on Idempotency-Key, webhooks and Slack do not.

const (
	// SEND_ATTEMPTS is the in-process attempt budget for one notification.
	SEND_ATTEMPTS = 3
	// SEND_RETRY_BASE doubles per in-process retry, capped at SEND_RETRY_MAX.
	SEND_RETRY_BASE = 2 * time.Second
	SEND_RETRY_MAX  = 30 * time.Second

	// OUTBOX_POLL_INTERVAL is how often RunOutbox looks for due rows.
	OUTBOX_POLL_INTERVAL = 30 * time.Second
	// OUTBOX_BATCH is the most rows one poll sends.
	OUTBOX_BATCH = 50
	// OUTBOX_LEASE is how long a sender owns a row. It must exceed one
	// in-process retry cycle (3 sends of at most 30s plus 2s+4s of backoff);
	// a sender that dies leaves the row to the worker once it expires.
	OUTBOX_LEASE = 5 * time.Minute
	// OUTBOX_RETRY_BASE doubles per outbox attempt, capped at OUTBOX_RETRY_MAX.
	OUTBOX_RETRY_BASE = 1 * time.Minute
	OUTBOX_RETRY_MAX  = 30 * time.Minute
	// OUTBOX_MAX_ATTEMPTS and OUTBOX_MAX_AGE end the retrying: an alert
	// delivered six hours late is noise, and its age is on the mail anyway.
	OUTBOX_MAX_ATTEMPTS = 12
	OUTBOX_MAX_AGE      = 6 * time.Hour
	// OUTBOX_FAILED_RETENTION is how long a given-up row stays as the record.
	OUTBOX_FAILED_RETENTION = 30 * 24 * time.Hour
	// OUTBOX_PRUNE_EVERY is how many polls pass between prunes (~1h).
	OUTBOX_PRUNE_EVERY = 120
)

// IsTransient reports whether a delivery failure is worth retrying: DNS
// failures other than NXDOMAIN, timeouts, refused or reset connections, SMTP
// 4xx replies (421/450/451/452 — "try again later"), HTTP 408/429/5xx, and a
// Courier 429/5xx. A bad config, a 4xx from an HTTP destination, an SMTP 5xx,
// a TLS failure or a fully suppressed Courier send is permanent: retrying
// cannot fix it and only delays the operator learning about it.
func IsTransient(err error) bool {
	if err == nil {
		return false
	}
	var ne *NotifyError
	if errors.As(err, &ne) {
		switch ne.Stage {
		case "config", "suppressed":
			return false
		}
		if ne.Retryable {
			return true
		}
		if ne.StatusCode != 0 {
			return ne.StatusCode == http.StatusRequestTimeout || ne.StatusCode == http.StatusTooManyRequests || ne.StatusCode >= 500
		}
	}
	var smtpErr *textproto.Error
	if errors.As(err, &smtpErr) {
		return smtpErr.Code >= 400 && smtpErr.Code < 500
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return dnsErr.IsTemporary || dnsErr.IsTimeout || !dnsErr.IsNotFound
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return true
	}
	for _, target := range []error{
		syscall.ECONNREFUSED, syscall.ECONNRESET, syscall.ECONNABORTED, syscall.EPIPE,
		syscall.ETIMEDOUT, syscall.EHOSTUNREACH, syscall.ENETUNREACH,
		io.EOF, io.ErrUnexpectedEOF, context.DeadlineExceeded,
	} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// backoff is base·2^(n-1), capped.
func backoff(base, max time.Duration, n int) time.Duration {
	if n < 1 {
		n = 1
	}
	d := base
	for i := 1; i < n; i++ {
		d *= 2
		if d >= max {
			return max
		}
	}
	if d > max {
		return max
	}
	return d
}

// outboxDelay is the wait before the next outbox attempt, given how many
// attempts (in-process ones included) have been made.
func outboxDelay(attempts int) time.Duration {
	return backoff(OUTBOX_RETRY_BASE, OUTBOX_RETRY_MAX, attempts-SEND_ATTEMPTS+1)
}

// outboxStore is the outbox's persistence; the SQL one is the real one, tests
// pass a fake.
type outboxStore interface {
	Enqueue(n structs.OutboxNotification) error
	HasPending(channelID, ruleID string) (bool, error)
	ListDue(now time.Time, limit int) ([]structs.OutboxNotification, error)
	Claim(id string, now, until time.Time) (bool, error)
	Delete(id string) error
	Reschedule(id string, attempts int, next time.Time, reason string) error
	Fail(id string, attempts int, reason string) error
	Prune(before time.Time) (int64, error)
	Channel(project, id string) (*structs.NotificationChannel, error)
}

type sqlOutboxStore struct{}

func (sqlOutboxStore) Enqueue(n structs.OutboxNotification) error {
	return query.EnqueueOutboxNotification(db.SQL, n)
}
func (sqlOutboxStore) HasPending(channelID, ruleID string) (bool, error) {
	return query.HasPendingOutboxNotification(db.SQL, channelID, ruleID)
}
func (sqlOutboxStore) ListDue(now time.Time, limit int) ([]structs.OutboxNotification, error) {
	return query.ListDueOutboxNotifications(db.SQL, now, limit)
}
func (sqlOutboxStore) Claim(id string, now, until time.Time) (bool, error) {
	return query.ClaimOutboxNotification(db.SQL, id, now, until)
}
func (sqlOutboxStore) Delete(id string) error { return query.DeleteOutboxNotification(db.SQL, id) }
func (sqlOutboxStore) Reschedule(id string, attempts int, next time.Time, reason string) error {
	return query.RescheduleOutboxNotification(db.SQL, id, attempts, next, reason)
}
func (sqlOutboxStore) Fail(id string, attempts int, reason string) error {
	return query.FailOutboxNotification(db.SQL, id, attempts, reason)
}
func (sqlOutboxStore) Prune(before time.Time) (int64, error) {
	return query.PruneFailedOutboxNotifications(db.SQL, before)
}
func (sqlOutboxStore) Channel(project, id string) (*structs.NotificationChannel, error) {
	return query.GetNotificationChannel(db.SQL, project, id)
}

// Delivery sends routed notifications through the retry and the outbox.
type Delivery struct {
	store outboxStore
	send  func(ch *structs.NotificationChannel, a AlertMail) error
	sleep func(ctx context.Context, d time.Duration) bool
	now   func() time.Time
}

// NewDelivery is the production Delivery over the notifier and MariaDB.
func NewDelivery(n *Notifier) *Delivery {
	return &Delivery{store: sqlOutboxStore{}, send: n.SendAlert, sleep: sleepCtx, now: time.Now}
}

// sleepCtx waits d, or returns false as soon as ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// sendWithRetry makes up to SEND_ATTEMPTS sends, retrying only temporary
// failures, and reports how many it made.
func (d *Delivery) sendWithRetry(ctx context.Context, ch *structs.NotificationChannel, mail AlertMail) (int, error) {
	for attempt := 1; ; attempt++ {
		err := d.send(ch, mail)
		if err == nil || !IsTransient(err) || attempt >= SEND_ATTEMPTS {
			return attempt, err
		}
		if !d.sleep(ctx, backoff(SEND_RETRY_BASE, SEND_RETRY_MAX, attempt)) {
			return attempt, err
		}
	}
}

// Deliver sends one routed notification: outbox row first, then the
// in-process retry, then whatever the outcome calls for. It blocks for the
// retries, so the router calls it on the per-channel goroutine.
func (d *Delivery) Deliver(ctx context.Context, ch *structs.NotificationChannel, mail AlertMail, project string) {
	start := d.now()
	fields := map[string]any{
		"channel_id":   ch.ID,
		"channel_type": ch.Type,
		"rule_id":      mail.RuleID,
		"project":      project,
		"alert_status": mail.Status,
	}

	id := uuid.NewString()
	queued := false
	payload, err := json.Marshal(mail)
	if err == nil {
		// An older notification for this (channel, rule) still waiting means
		// the channel is failing: queue behind it so the worker delivers the
		// two in order, rather than a resolution overtaking its firing.
		if behind, herr := d.store.HasPending(ch.ID, mail.RuleID); herr == nil && behind {
			if err = d.store.Enqueue(structs.OutboxNotification{
				ID: id, Project: project, ChannelID: ch.ID, RuleID: mail.RuleID, AlertStatus: mail.Status,
				Payload: string(payload), NextAttemptAt: start,
			}); err == nil {
				telemetry.Debug(ctx, "alert.notify.queued", withFields(fields, map[string]any{"reason": "older_notification_pending"}))
				return
			}
		} else {
			lease := start.Add(OUTBOX_LEASE)
			err = d.store.Enqueue(structs.OutboxNotification{
				ID: id, Project: project, ChannelID: ch.ID, RuleID: mail.RuleID, AlertStatus: mail.Status,
				Payload: string(payload), NextAttemptAt: start, LockedUntil: &lease,
			})
		}
		queued = err == nil
	}
	if !queued {
		telemetry.WarnCoalesced(ctx, "alert.outbox.enqueue.failed", "alert.outbox.enqueue.failed", err, withFields(fields, map[string]any{
			"dependency": "mariadb",
			"outcome":    "sent without a durable retry: if every attempt fails, this notification is lost",
		}))
	}

	attempts, sendErr := d.sendWithRetry(ctx, ch, mail)
	fields["attempts"] = attempts
	fields["duration_ms"] = d.now().Sub(start).Milliseconds()

	if sendErr == nil {
		if queued {
			if derr := d.store.Delete(id); derr != nil {
				telemetry.WarnCoalesced(ctx, "alert.outbox.delete.failed", "alert.outbox.delete.failed", derr, withFields(fields, map[string]any{
					"dependency": "mariadb",
					"outcome":    "delivered, but the outbox row remains: the worker may send it again once its lease expires",
				}))
			}
		}
		if attempts > 1 {
			telemetry.Info(ctx, "alert.notify.recovered", withFields(fields, map[string]any{"via": "in_process_retry"}))
			return
		}
		telemetry.Debug(ctx, "alert.notify.sent", fields)
		return
	}

	reason := DeliveryReason(ch.Type, sendErr)
	if queued && IsTransient(sendErr) {
		next := d.now().Add(outboxDelay(attempts))
		if rerr := d.store.Reschedule(id, attempts, next, reason); rerr != nil {
			telemetry.WarnCoalesced(ctx, "alert.outbox.reschedule.failed", "alert.outbox.reschedule.failed", rerr, withFields(fields, map[string]any{
				"dependency": "mariadb",
				"outcome":    "the worker retries it once its lease expires",
			}))
		}
		telemetry.WarnCoalesced(ctx, "alert.notify.deferred:"+ch.ID, "alert.notify.deferred", sendErr, withFields(fields, map[string]any{
			"retry_at": next.UTC().Format(time.RFC3339),
			"reason":   "temporary_failure",
			"outcome":  "queued in the outbox; it is retried until delivered or OUTBOX_MAX_AGE passes",
		}))
		return
	}
	if queued {
		if ferr := d.store.Fail(id, attempts, reason); ferr != nil {
			telemetry.WarnCoalesced(ctx, "alert.outbox.fail.failed", "alert.outbox.fail.failed", ferr, withFields(fields, map[string]any{"dependency": "mariadb"}))
		}
	}
	outcome := "alert not delivered to this channel"
	failReason := "permanent_failure"
	if !queued {
		failReason = "delivery_failed_no_outbox"
	}
	telemetry.ErrorCoalesced(ctx, "alert.notify.failed:"+ch.ID, "alert.notify.failed", sendErr, withFields(fields, map[string]any{
		"reason":  failReason,
		"outcome": outcome,
	}))
}

// RunOutbox re-sends due outbox rows until ctx is done: once at start (so a
// restart picks up what the last process left), then every
// OUTBOX_POLL_INTERVAL. Data plane only, beside the evaluator.
func (d *Delivery) RunOutbox(ctx context.Context) {
	ticker := time.NewTicker(OUTBOX_POLL_INTERVAL)
	defer ticker.Stop()
	for polls := 0; ; polls++ {
		d.processDue(ctx)
		if polls%OUTBOX_PRUNE_EVERY == 0 {
			d.prune(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (d *Delivery) prune(ctx context.Context) {
	n, err := d.store.Prune(d.now().Add(-OUTBOX_FAILED_RETENTION))
	if err != nil {
		telemetry.WarnCoalesced(ctx, "alert.outbox.prune.failed", "alert.outbox.prune.failed", err, map[string]any{"dependency": "mariadb"})
		return
	}
	if n > 0 {
		telemetry.Debug(ctx, "alert.outbox.pruned", map[string]any{"rows": n})
	}
}

// processDue sends every due row it can claim, oldest first.
func (d *Delivery) processDue(ctx context.Context) {
	now := d.now()
	due, err := d.store.ListDue(now, OUTBOX_BATCH)
	if err != nil {
		telemetry.ErrorCoalesced(ctx, "alert.outbox.list.failed", "alert.outbox.list.failed", err, map[string]any{
			"dependency": "mariadb",
			"outcome":    "no queued notification is retried this poll",
		})
		return
	}
	for _, n := range due {
		if ctx.Err() != nil {
			return
		}
		now := d.now()
		won, err := d.store.Claim(n.ID, now, now.Add(OUTBOX_LEASE))
		if err != nil || !won {
			continue
		}
		d.retryOne(ctx, n)
	}
}

// retryOne makes one outbox attempt at a claimed row.
func (d *Delivery) retryOne(ctx context.Context, n structs.OutboxNotification) {
	now := d.now()
	fields := map[string]any{
		"channel_id":   n.ChannelID,
		"rule_id":      n.RuleID,
		"project":      n.Project,
		"alert_status": n.AlertStatus,
		"outbox_id":    n.ID,
	}

	// The channel is re-read in the row's project, so the outbox can never
	// send into another tenant's destination, and a channel edited since the
	// alert fired is sent with its current config.
	ch, err := d.store.Channel(n.Project, n.ChannelID)
	if err != nil {
		// MariaDB, not the channel: try again later without spending an attempt.
		_ = d.store.Reschedule(n.ID, n.Attempts, now.Add(OUTBOX_RETRY_BASE), "the channel could not be read")
		telemetry.WarnCoalesced(ctx, "alert.channel.load.failed:"+n.ChannelID, "alert.channel.load.failed", err, withFields(fields, map[string]any{
			"dependency": "mariadb",
			"outcome":    "the queued notification is retried next poll",
		}))
		return
	}
	if ch == nil {
		d.giveUp(ctx, n, n.Attempts, "the channel was deleted", nil, withFields(fields, map[string]any{"reason": "channel_deleted"}))
		return
	}
	fields["channel_type"] = ch.Type

	var mail AlertMail
	if err := json.Unmarshal([]byte(n.Payload), &mail); err != nil {
		d.giveUp(ctx, n, n.Attempts, "the queued notification could not be read", err, withFields(fields, map[string]any{"reason": "unreadable_payload"}))
		return
	}

	attempts := n.Attempts + 1
	fields["attempts"] = attempts
	sendErr := d.send(ch, mail)
	if sendErr == nil {
		if err := d.store.Delete(n.ID); err != nil {
			telemetry.WarnCoalesced(ctx, "alert.outbox.delete.failed", "alert.outbox.delete.failed", err, withFields(fields, map[string]any{
				"dependency": "mariadb",
				"outcome":    "delivered, but the outbox row remains and may be sent again",
			}))
		}
		telemetry.Info(ctx, "alert.notify.recovered", withFields(fields, map[string]any{
			"via":      "outbox",
			"delay_ms": now.Sub(n.CreatedAt).Milliseconds(),
		}))
		return
	}

	reason := DeliveryReason(ch.Type, sendErr)
	switch {
	case !IsTransient(sendErr):
		d.giveUp(ctx, n, attempts, reason, sendErr, withFields(fields, map[string]any{"reason": "permanent_failure"}))
	case attempts >= OUTBOX_MAX_ATTEMPTS || now.Sub(n.CreatedAt) >= OUTBOX_MAX_AGE:
		d.giveUp(ctx, n, attempts, reason, sendErr, withFields(fields, map[string]any{"reason": "retries_exhausted"}))
	default:
		next := now.Add(outboxDelay(attempts))
		if err := d.store.Reschedule(n.ID, attempts, next, reason); err != nil {
			telemetry.WarnCoalesced(ctx, "alert.outbox.reschedule.failed", "alert.outbox.reschedule.failed", err, withFields(fields, map[string]any{"dependency": "mariadb"}))
		}
		telemetry.WarnCoalesced(ctx, "alert.notify.deferred:"+n.ChannelID, "alert.notify.deferred", sendErr, withFields(fields, map[string]any{
			"retry_at": next.UTC().Format(time.RFC3339),
			"reason":   "temporary_failure",
			"outcome":  "still queued in the outbox",
		}))
	}
}

// giveUp marks a row failed and reports the lost notification.
func (d *Delivery) giveUp(ctx context.Context, n structs.OutboxNotification, attempts int, reason string, err error, fields map[string]any) {
	if ferr := d.store.Fail(n.ID, attempts, reason); ferr != nil {
		telemetry.WarnCoalesced(ctx, "alert.outbox.fail.failed", "alert.outbox.fail.failed", ferr, withFields(fields, map[string]any{"dependency": "mariadb"}))
	}
	if err == nil {
		err = errors.New(reason)
	}
	telemetry.ErrorCoalesced(ctx, "alert.notify.failed:"+n.ChannelID, "alert.notify.failed", err, withFields(fields, map[string]any{
		"outcome": "alert not delivered to this channel; the outbox gave up on it",
	}))
}

// withFields is base plus extra, as a new map.
func withFields(base, extra map[string]any) map[string]any {
	out := make(map[string]any, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}
