package query

import (
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/aidenappl/monitor-core/db"
	"github.com/aidenappl/monitor-core/structs"
)

// THE NOTIFICATION OUTBOX (migration 140) — undelivered alert notifications.
//
// UNSCOPED BY DESIGN, like ListEnabledAlertRules: its only readers are the
// router (which writes the row for a rule whose project it already holds) and
// the zone-wide outbox worker, which has no request and must retry every
// project's notifications. There is no HTTP surface over this table; a row is
// addressed by a server-minted UUID that never leaves the process. The project
// is stored so the worker can re-read the channel IN THAT PROJECT — the channel
// lookup is where tenancy is enforced, exactly as in Router.Route.

const notificationOutboxTable = "monitor.notification_outbox"

// MAX_OUTBOX_ERROR_LENGTH matches last_error VARCHAR(500).
const MAX_OUTBOX_ERROR_LENGTH = 500

var notificationOutboxColumns = []string{
	"id", "project", "channel_id", "rule_id", "alert_status", "payload", "status",
	"attempts", "next_attempt_at", "locked_until", "last_error", "created_at",
}

// ErrIncompleteOutboxNotification refuses a row missing a field the worker
// needs to send it later.
var ErrIncompleteOutboxNotification = errors.New("outbox notification needs id, project, channel_id and payload")

// EnqueueOutboxNotification records a notification before it is sent. The
// caller sets LockedUntil when it is about to send the row itself, so the
// worker leaves it alone until that lease expires.
func EnqueueOutboxNotification(engine db.Queryable, n structs.OutboxNotification) error {
	if n.ID == "" || n.Project == "" || n.ChannelID == "" || n.Payload == "" {
		return ErrIncompleteOutboxNotification
	}
	qStr, args, err := sq.Insert(notificationOutboxTable).
		Columns("id", "project", "channel_id", "rule_id", "alert_status", "payload", "status", "attempts", "next_attempt_at", "locked_until").
		Values(n.ID, n.Project, n.ChannelID, n.RuleID, n.AlertStatus, n.Payload, structs.OUTBOX_PENDING, n.Attempts, n.NextAttemptAt, n.LockedUntil).
		ToSql()
	if err != nil {
		return fmt.Errorf("failed to build sql query: %w", err)
	}
	if _, err := engine.Exec(qStr, args...); err != nil {
		return fmt.Errorf("failed to enqueue notification: %w", err)
	}
	return nil
}

// noOlderPendingSibling keeps a row back while an older pending row for the
// same (channel, rule) exists, so a resolution is never delivered ahead of
// the firing it resolves — even when the firing is waiting out a backoff.
const noOlderPendingSibling = "NOT EXISTS (SELECT 1 FROM monitor.notification_outbox AS older" +
	" WHERE older.channel_id = monitor.notification_outbox.channel_id" +
	" AND older.rule_id = monitor.notification_outbox.rule_id" +
	" AND older.status = 'pending'" +
	" AND older.created_at < monitor.notification_outbox.created_at)"

// ListDueOutboxNotifications returns pending rows whose next attempt is due,
// whose lease (if any) has expired and that have no older pending sibling for
// the same (channel, rule), oldest first.
func ListDueOutboxNotifications(engine db.Queryable, now time.Time, limit int) ([]structs.OutboxNotification, error) {
	if limit <= 0 || limit > db.MAX_LIMIT {
		limit = db.DEFAULT_LIMIT
	}
	qStr, args, err := sq.Select(notificationOutboxColumns...).
		From(notificationOutboxTable).
		Where(sq.Eq{"status": structs.OUTBOX_PENDING}).
		Where(sq.LtOrEq{"next_attempt_at": now}).
		Where(sq.Or{sq.Eq{"locked_until": nil}, sq.Lt{"locked_until": now}}).
		Where(noOlderPendingSibling).
		OrderBy("created_at ASC").
		Limit(uint64(limit)).
		ToSql()
	if err != nil {
		return nil, fmt.Errorf("failed to build sql query: %w", err)
	}
	rows, err := engine.Query(qStr, args...)
	if err != nil {
		return nil, fmt.Errorf("failed to list due notifications: %w", err)
	}
	defer rows.Close()

	var out []structs.OutboxNotification
	for rows.Next() {
		var n structs.OutboxNotification
		if err := rows.Scan(&n.ID, &n.Project, &n.ChannelID, &n.RuleID, &n.AlertStatus, &n.Payload, &n.Status,
			&n.Attempts, &n.NextAttemptAt, &n.LockedUntil, &n.LastError, &n.CreatedAt); err != nil {
			return nil, fmt.Errorf("failed to scan notification: %w", err)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read notifications: %w", err)
	}
	return out, nil
}

// HasPendingOutboxNotification reports whether a notification for this
// (channel, rule) is still waiting in the outbox. The router queues behind it
// rather than sending directly, to keep that pair's notifications in order.
func HasPendingOutboxNotification(engine db.Queryable, channelID, ruleID string) (bool, error) {
	qStr, args, err := sq.Select("1").
		From(notificationOutboxTable).
		Where(sq.Eq{"channel_id": channelID, "rule_id": ruleID, "status": structs.OUTBOX_PENDING}).
		Limit(1).
		ToSql()
	if err != nil {
		return false, fmt.Errorf("failed to build sql query: %w", err)
	}
	rows, err := engine.Query(qStr, args...)
	if err != nil {
		return false, fmt.Errorf("failed to check pending notifications: %w", err)
	}
	defer rows.Close()
	found := rows.Next()
	return found, rows.Err()
}

// ClaimOutboxNotification takes the lease on one due row and reports whether
// this caller won it. The conditions are repeated in the UPDATE's own WHERE,
// so two workers (or a worker and a slow router goroutine) can never both
// send the row: the first UPDATE to commit changes it, the second matches 0.
func ClaimOutboxNotification(engine db.Queryable, id string, now, leaseUntil time.Time) (bool, error) {
	qStr, args, err := sq.Update(notificationOutboxTable).
		Set("locked_until", leaseUntil).
		Where(sq.Eq{"id": id, "status": structs.OUTBOX_PENDING}).
		Where(sq.Or{sq.Eq{"locked_until": nil}, sq.Lt{"locked_until": now}}).
		ToSql()
	if err != nil {
		return false, fmt.Errorf("failed to build sql query: %w", err)
	}
	res, err := engine.Exec(qStr, args...)
	if err != nil {
		return false, fmt.Errorf("failed to claim notification: %w", err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to read claim result: %w", err)
	}
	return affected == 1, nil
}

// DeleteOutboxNotification removes a delivered row.
func DeleteOutboxNotification(engine db.Queryable, id string) error {
	qStr, args, err := sq.Delete(notificationOutboxTable).Where(sq.Eq{"id": id}).ToSql()
	if err != nil {
		return fmt.Errorf("failed to build sql query: %w", err)
	}
	if _, err := engine.Exec(qStr, args...); err != nil {
		return fmt.Errorf("failed to delete notification: %w", err)
	}
	return nil
}

// RescheduleOutboxNotification records a temporary failure and releases the
// lease, so the worker picks the row up again at next.
func RescheduleOutboxNotification(engine db.Queryable, id string, attempts int, next time.Time, reason string) error {
	qStr, args, err := sq.Update(notificationOutboxTable).
		Set("attempts", attempts).
		Set("next_attempt_at", next).
		Set("locked_until", nil).
		Set("last_error", truncateOutboxError(reason)).
		Where(sq.Eq{"id": id, "status": structs.OUTBOX_PENDING}).
		ToSql()
	if err != nil {
		return fmt.Errorf("failed to build sql query: %w", err)
	}
	if _, err := engine.Exec(qStr, args...); err != nil {
		return fmt.Errorf("failed to reschedule notification: %w", err)
	}
	return nil
}

// FailOutboxNotification marks a row as given up on: a permanent failure, a
// deleted channel, or a spent retry budget. The row is kept as the record of
// the loss until PruneFailedOutboxNotifications removes it.
func FailOutboxNotification(engine db.Queryable, id string, attempts int, reason string) error {
	qStr, args, err := sq.Update(notificationOutboxTable).
		Set("status", structs.OUTBOX_FAILED).
		Set("attempts", attempts).
		Set("locked_until", nil).
		Set("last_error", truncateOutboxError(reason)).
		Where(sq.Eq{"id": id}).
		ToSql()
	if err != nil {
		return fmt.Errorf("failed to build sql query: %w", err)
	}
	if _, err := engine.Exec(qStr, args...); err != nil {
		return fmt.Errorf("failed to mark notification failed: %w", err)
	}
	return nil
}

// PruneFailedOutboxNotifications deletes failed rows last touched before
// `before`, and reports how many went.
func PruneFailedOutboxNotifications(engine db.Queryable, before time.Time) (int64, error) {
	qStr, args, err := sq.Delete(notificationOutboxTable).
		Where(sq.Eq{"status": structs.OUTBOX_FAILED}).
		Where(sq.Lt{"updated_at": before}).
		ToSql()
	if err != nil {
		return 0, fmt.Errorf("failed to build sql query: %w", err)
	}
	res, err := engine.Exec(qStr, args...)
	if err != nil {
		return 0, fmt.Errorf("failed to prune notifications: %w", err)
	}
	return res.RowsAffected()
}

func truncateOutboxError(reason string) any {
	if reason == "" {
		return nil
	}
	if r := []rune(reason); len(r) > MAX_OUTBOX_ERROR_LENGTH {
		return string(r[:MAX_OUTBOX_ERROR_LENGTH])
	}
	return reason
}
