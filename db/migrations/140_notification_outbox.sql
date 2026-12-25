-- The notification outbox: alert notifications that have not been delivered yet.
--
-- On 20-21 Dec 2026 ten alert.notify.failed events lost alerts outright: SMTP to
-- smtp.gmail.com failed with "server misbehaving" from Docker's embedded resolver
-- (127.0.0.11) and once with a Gmail 451. A send was a single attempt on a
-- goroutine, so a transient DNS blip or a temporary SMTP refusal was the end of
-- that notification, and a restart lost anything in flight.
--
-- alerts.Router now writes a row here BEFORE it sends, retries temporary
-- failures in process with a capped backoff, and on giving up for now leaves the
-- row pending with a next_attempt_at. alerts.RunOutbox (data plane) re-sends due
-- rows every 30s, so a notification survives a restart. A delivered row is
-- DELETEd; a permanent failure, a deleted channel, or a row past its retry budget
-- is kept as status 'failed' (pruned after 30 days) so the loss is on record.
--
--   payload       the alerts.AlertMail JSON: rule name, status, value, message.
--                 NEVER the channel config — the channel is re-read by id at send
--                 time, so a credential is never copied into this table.
--   locked_until  a lease: whoever set it (the router's goroutine, or the outbox
--                 worker after a conditional UPDATE) is sending this row. An
--                 expired lease means that sender died, and the row is fair game.
--   last_error    alerts.DeliveryReason output — the failure's class, never a
--                 URL or an address.
--
-- ORDER: notifications for one (channel, rule) are delivered oldest first. A
-- resolution must not reach someone before the firing it resolves, so a row is
-- not due while an older pending row for the same pair exists, and the router
-- queues instead of sending directly when one does
-- (idx_notification_outbox_order).
--
-- No foreign keys, for the reason 111 gives: a RESTRICT FK would make a channel
-- or rule with a pending notification undeletable. The worker treats a missing
-- channel as a permanent failure.

CREATE TABLE IF NOT EXISTS monitor.notification_outbox (
    id              CHAR(36)                  NOT NULL PRIMARY KEY,
    project         VARCHAR(30)               NOT NULL,
    channel_id      CHAR(36)                  NOT NULL,
    rule_id         CHAR(36)                  NOT NULL,
    alert_status    VARCHAR(20)               NOT NULL,
    payload         LONGTEXT                  NOT NULL,
    status          ENUM('pending','failed')  NOT NULL DEFAULT 'pending',
    attempts        INT UNSIGNED              NOT NULL DEFAULT 0,
    next_attempt_at DATETIME(3)               NOT NULL,
    locked_until    DATETIME(3)               NULL,
    last_error      VARCHAR(500)              NULL,
    created_at      DATETIME(3)               NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at      DATETIME(3)               NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    KEY idx_notification_outbox_due (status, next_attempt_at),
    KEY idx_notification_outbox_order (channel_id, rule_id, status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
