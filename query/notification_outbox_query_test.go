package query

import (
	"errors"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/aidenappl/monitor-core/structs"
)

func TestEnqueueOutboxNotificationRefusesAnIncompleteRow(t *testing.T) {
	mockDB, _, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer mockDB.Close()
	err = EnqueueOutboxNotification(mockDB, structs.OutboxNotification{ID: "x", ChannelID: "c", Payload: "{}"})
	if !errors.Is(err, ErrIncompleteOutboxNotification) {
		t.Fatalf("a row with no project could never be re-sent in its project: %v", err)
	}
}

// TestClaimIsConditional: the claim repeats "pending and unleased" in its own
// WHERE, so of two senders only the first UPDATE wins.
func TestClaimIsConditional(t *testing.T) {
	mockDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer mockDB.Close()
	now := time.Now()
	mock.ExpectExec(`UPDATE monitor.notification_outbox SET locked_until = \? WHERE id = \? AND status = \? AND \(locked_until IS NULL OR locked_until < \?\)`).
		WithArgs(now.Add(time.Minute), "ob-1", structs.OUTBOX_PENDING, now).
		WillReturnResult(sqlmock.NewResult(0, 0))

	won, err := ClaimOutboxNotification(mockDB, "ob-1", now, now.Add(time.Minute))
	if err != nil || won {
		t.Fatalf("won = %v, err = %v; 0 rows affected means another sender has it", won, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

// TestListDueKeepsOrderPerChannelAndRule: a row waits while an older pending
// row for the same (channel, rule) exists.
func TestListDueKeepsOrderPerChannelAndRule(t *testing.T) {
	mockDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer mockDB.Close()
	now := time.Now()
	mock.ExpectQuery(`WHERE status = \? AND next_attempt_at <= \? AND \(locked_until IS NULL OR locked_until < \?\) AND NOT EXISTS \(SELECT 1 FROM monitor.notification_outbox AS older .*older.created_at < monitor.notification_outbox.created_at\) ORDER BY created_at ASC LIMIT 50`).
		WithArgs(structs.OUTBOX_PENDING, now, now).
		WillReturnRows(sqlmock.NewRows(notificationOutboxColumns).
			AddRow("ob-1", "default", "ch-1", "rule-1", "firing", "{}", "pending", 3, now, nil, "DNS lookup failed", now))

	rows, err := ListDueOutboxNotifications(mockDB, now, 50)
	if err != nil {
		t.Fatalf("ListDueOutboxNotifications: %v", err)
	}
	if len(rows) != 1 || rows[0].Attempts != 3 || rows[0].LastError == nil {
		t.Fatalf("rows %+v", rows)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}

func TestRescheduleReleasesTheLease(t *testing.T) {
	mockDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer mockDB.Close()
	next := time.Now()
	mock.ExpectExec(`UPDATE monitor.notification_outbox SET attempts = \?, next_attempt_at = \?, locked_until = \?, last_error = \? WHERE id = \? AND status = \?`).
		WithArgs(4, next, nil, "DNS lookup failed for smtp.gmail.com", "ob-1", structs.OUTBOX_PENDING).
		WillReturnResult(sqlmock.NewResult(0, 1))
	if err := RescheduleOutboxNotification(mockDB, "ob-1", 4, next, "DNS lookup failed for smtp.gmail.com"); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Error(err)
	}
}
