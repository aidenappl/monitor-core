package structs

import "time"

// Outbox statuses. A delivered row is deleted rather than marked, so there is
// no "sent".
const (
	OUTBOX_PENDING = "pending"
	OUTBOX_FAILED  = "failed"
)

// OutboxNotification is one alert notification not yet delivered
// (monitor.notification_outbox, migration 140). Payload is the alerts.AlertMail
// JSON; the channel's config is never copied here — it is re-read by
// ChannelID when the row is sent.
type OutboxNotification struct {
	ID            string     `json:"id"`
	Project       string     `json:"project"`
	ChannelID     string     `json:"channel_id"`
	RuleID        string     `json:"rule_id"`
	AlertStatus   string     `json:"alert_status"`
	Payload       string     `json:"-"`
	Status        string     `json:"status"`
	Attempts      int        `json:"attempts"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	LockedUntil   *time.Time `json:"locked_until"`
	LastError     *string    `json:"last_error"`
	CreatedAt     time.Time  `json:"created_at"`
}
