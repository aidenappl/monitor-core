package alerts

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/textproto"
	"os"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aidenappl/monitor-core/structs"
)

func TestIsTransient(t *testing.T) {
	// The two failures from 20-21 Dec 2026, as smtp.SendMail returns them.
	misbehaving := &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "server misbehaving", Name: "smtp.gmail.com", Server: "127.0.0.11:53", IsTemporary: true}}
	gmail451 := &textproto.Error{Code: 451, Msg: "4.3.0 Mail server temporarily rejected message"}

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"DNS server misbehaving", notifyError("email", "send", fmt.Errorf("email send failed: %w", misbehaving)), true},
		{"DNS NXDOMAIN", &net.DNSError{Err: "no such host", Name: "nope.invalid", IsNotFound: true}, false},
		{"SMTP 451", notifyError("email", "send", fmt.Errorf("email send failed: %w", gmail451)), true},
		{"SMTP 421", &textproto.Error{Code: 421, Msg: "try later"}, true},
		{"SMTP 550", &textproto.Error{Code: 550, Msg: "no such user"}, false},
		{"SMTP 535 bad credentials", &textproto.Error{Code: 535, Msg: "auth failed"}, false},
		{"HTTP 503", &NotifyError{ChannelType: "webhook", Stage: "response", StatusCode: 503, Err: errors.New("x")}, true},
		{"HTTP 429", &NotifyError{ChannelType: "slack", Stage: "response", StatusCode: 429, Err: errors.New("x")}, true},
		{"HTTP 408", &NotifyError{ChannelType: "webhook", Stage: "response", StatusCode: 408, Err: errors.New("x")}, true},
		{"HTTP 404", &NotifyError{ChannelType: "webhook", Stage: "response", StatusCode: 404, Err: errors.New("x")}, false},
		{"config", notifyError("email", "config", errors.New("to is required")), false},
		{"suppressed", &NotifyError{ChannelType: "email", Stage: "suppressed", Err: errors.New("x")}, false},
		{"courier retryable", &NotifyError{ChannelType: "email", Stage: "courier", Retryable: true, Err: errors.New("courier error")}, true},
		{"connection refused", notifyError("webhook", "request", fmt.Errorf("w: %w", &net.OpError{Op: "dial", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)})), true},
		{"connection reset", fmt.Errorf("x: %w", syscall.ECONNRESET), true},
		{"timeout", &net.OpError{Op: "read", Err: timeoutErr{}}, true},
		{"deadline", fmt.Errorf("x: %w", context.DeadlineExceeded), true},
		{"TLS", fmt.Errorf("x: %w", x509.UnknownAuthorityError{}), false},
		{"unclassified", errors.New("boom"), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsTransient(tc.err); got != tc.want {
				t.Fatalf("IsTransient(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestBackoffIsCapped(t *testing.T) {
	want := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, w := range want {
		if got := backoff(SEND_RETRY_BASE, SEND_RETRY_MAX, i+1); got != w {
			t.Errorf("backoff(%d) = %v, want %v", i+1, got, w)
		}
	}
	// The first outbox wait follows the in-process attempts.
	if got := outboxDelay(SEND_ATTEMPTS); got != OUTBOX_RETRY_BASE {
		t.Errorf("outboxDelay(%d) = %v, want %v", SEND_ATTEMPTS, got, OUTBOX_RETRY_BASE)
	}
	if got := outboxDelay(100); got != OUTBOX_RETRY_MAX {
		t.Errorf("outboxDelay(100) = %v, want the cap %v", got, OUTBOX_RETRY_MAX)
	}
}

// fakeStore records every outbox call.
type fakeStore struct {
	mu          sync.Mutex
	enqueued    []structs.OutboxNotification
	enqueueErr  error
	pending     bool
	due         []structs.OutboxNotification
	claimLost   bool
	deleted     []string
	rescheduled []rescheduleCall
	failed      []failCall
	channel     *structs.NotificationChannel
	channelErr  error
}

type rescheduleCall struct {
	id       string
	attempts int
	next     time.Time
}

type failCall struct {
	id       string
	attempts int
	reason   string
}

func (f *fakeStore) Enqueue(n structs.OutboxNotification) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.enqueueErr != nil {
		return f.enqueueErr
	}
	f.enqueued = append(f.enqueued, n)
	return nil
}
func (f *fakeStore) HasPending(string, string) (bool, error) { return f.pending, nil }
func (f *fakeStore) ListDue(time.Time, int) ([]structs.OutboxNotification, error) {
	return f.due, nil
}
func (f *fakeStore) Claim(string, time.Time, time.Time) (bool, error) { return !f.claimLost, nil }
func (f *fakeStore) Delete(id string) error {
	f.deleted = append(f.deleted, id)
	return nil
}
func (f *fakeStore) Reschedule(id string, attempts int, next time.Time, _ string) error {
	f.rescheduled = append(f.rescheduled, rescheduleCall{id, attempts, next})
	return nil
}
func (f *fakeStore) Fail(id string, attempts int, reason string) error {
	f.failed = append(f.failed, failCall{id, attempts, reason})
	return nil
}
func (f *fakeStore) Prune(time.Time) (int64, error) { return 0, nil }
func (f *fakeStore) Channel(string, string) (*structs.NotificationChannel, error) {
	return f.channel, f.channelErr
}

var testNow = time.Date(2026, 12, 21, 3, 0, 0, 0, time.UTC)

// newTestDelivery returns a Delivery whose sends answer from errs in order
// (nil once exhausted) and whose sleeps are recorded, not waited.
func newTestDelivery(store *fakeStore, errs ...error) (*Delivery, *int, *[]time.Duration) {
	sends := 0
	var sleeps []time.Duration
	d := &Delivery{
		store: store,
		send: func(*structs.NotificationChannel, AlertMail) error {
			sends++
			if sends <= len(errs) {
				return errs[sends-1]
			}
			return nil
		},
		sleep: func(_ context.Context, dur time.Duration) bool { sleeps = append(sleeps, dur); return true },
		now:   func() time.Time { return testNow },
	}
	return d, &sends, &sleeps
}

var (
	errDNS  = notifyError("email", "send", &net.DNSError{Err: "server misbehaving", Name: "smtp.gmail.com", IsTemporary: true})
	errPerm = notifyError("email", "send", &textproto.Error{Code: 550, Msg: "no"})
	testCh  = &structs.NotificationChannel{ID: "ch-1", Project: "default", Type: "email"}
	testMsg = AlertMail{RuleID: "rule-1", RuleName: "CPU high", Status: "firing", Value: 97, At: testNow}
)

func TestDeliverSucceedsAfterTransientFailures(t *testing.T) {
	store := &fakeStore{}
	d, sends, sleeps := newTestDelivery(store, errDNS, errDNS)
	d.Deliver(context.Background(), testCh, testMsg, "default")

	if *sends != 3 {
		t.Fatalf("sends = %d, want 3", *sends)
	}
	if len(*sleeps) != 2 || (*sleeps)[0] != 2*time.Second || (*sleeps)[1] != 4*time.Second {
		t.Errorf("sleeps = %v, want [2s 4s]", *sleeps)
	}
	if len(store.enqueued) != 1 || store.enqueued[0].LockedUntil == nil {
		t.Fatalf("the row must be written, leased, BEFORE the first send: %+v", store.enqueued)
	}
	var payload AlertMail
	if err := json.Unmarshal([]byte(store.enqueued[0].Payload), &payload); err != nil || payload.RuleName != "CPU high" {
		t.Errorf("payload %q does not round-trip: %v", store.enqueued[0].Payload, err)
	}
	if len(store.deleted) != 1 || store.deleted[0] != store.enqueued[0].ID {
		t.Errorf("a delivered row must be deleted: %v", store.deleted)
	}
}

func TestDeliverQueuesWhatStillFails(t *testing.T) {
	store := &fakeStore{}
	d, sends, _ := newTestDelivery(store, errDNS, errDNS, errDNS)
	d.Deliver(context.Background(), testCh, testMsg, "default")

	if *sends != SEND_ATTEMPTS {
		t.Fatalf("sends = %d, want %d", *sends, SEND_ATTEMPTS)
	}
	if len(store.rescheduled) != 1 {
		t.Fatalf("a temporary failure must stay in the outbox: %+v", store)
	}
	r := store.rescheduled[0]
	if r.attempts != SEND_ATTEMPTS || !r.next.Equal(testNow.Add(OUTBOX_RETRY_BASE)) {
		t.Errorf("rescheduled %+v, want %d attempts and a retry at now+%v", r, SEND_ATTEMPTS, OUTBOX_RETRY_BASE)
	}
	if len(store.deleted)+len(store.failed) != 0 {
		t.Errorf("nothing may be deleted or failed: %+v", store)
	}
}

func TestDeliverDoesNotRetryAPermanentFailure(t *testing.T) {
	store := &fakeStore{}
	d, sends, sleeps := newTestDelivery(store, errPerm)
	d.Deliver(context.Background(), testCh, testMsg, "default")

	if *sends != 1 || len(*sleeps) != 0 {
		t.Fatalf("sends = %d, sleeps %v: a permanent failure is not retried", *sends, *sleeps)
	}
	if len(store.failed) != 1 || len(store.rescheduled) != 0 {
		t.Fatalf("the row must be marked failed: %+v", store)
	}
}

func TestDeliverStillSendsWhenTheOutboxIsDown(t *testing.T) {
	store := &fakeStore{enqueueErr: errors.New("mariadb down")}
	d, sends, _ := newTestDelivery(store)
	d.Deliver(context.Background(), testCh, testMsg, "default")

	if *sends != 1 {
		t.Fatalf("a broken outbox must not stop the send: sends = %d", *sends)
	}
	if len(store.deleted) != 0 {
		t.Errorf("there is no row to delete: %v", store.deleted)
	}
}

func TestDeliverQueuesBehindAnOlderPendingNotification(t *testing.T) {
	store := &fakeStore{pending: true}
	d, sends, _ := newTestDelivery(store)
	resolved := testMsg
	resolved.Status = "resolved"
	d.Deliver(context.Background(), testCh, resolved, "default")

	if *sends != 0 {
		t.Fatalf("a resolution must not overtake its pending firing: sends = %d", *sends)
	}
	if len(store.enqueued) != 1 || store.enqueued[0].LockedUntil != nil {
		t.Fatalf("queued without a lease, for the worker: %+v", store.enqueued)
	}
}

func TestDeliverStopsRetryingOnShutdown(t *testing.T) {
	store := &fakeStore{}
	d, sends, _ := newTestDelivery(store, errDNS, errDNS, errDNS)
	d.sleep = func(context.Context, time.Duration) bool { return false }
	d.Deliver(context.Background(), testCh, testMsg, "default")

	if *sends != 1 || len(store.rescheduled) != 1 {
		t.Fatalf("shutdown leaves the row for the next process: sends %d, %+v", *sends, store)
	}
}

func outboxRow(attempts int, age time.Duration) structs.OutboxNotification {
	payload, _ := json.Marshal(testMsg)
	return structs.OutboxNotification{
		ID: "ob-1", Project: "default", ChannelID: "ch-1", RuleID: "rule-1", AlertStatus: "firing",
		Payload: string(payload), Status: structs.OUTBOX_PENDING, Attempts: attempts, CreatedAt: testNow.Add(-age),
	}
}

func TestOutboxWorker(t *testing.T) {
	t.Run("delivered rows are deleted", func(t *testing.T) {
		store := &fakeStore{channel: testCh, due: []structs.OutboxNotification{outboxRow(3, time.Minute)}}
		d, sends, _ := newTestDelivery(store)
		d.processDue(context.Background())
		if *sends != 1 || len(store.deleted) != 1 {
			t.Fatalf("sends %d, deleted %v", *sends, store.deleted)
		}
	})
	t.Run("a temporary failure is rescheduled with one more attempt", func(t *testing.T) {
		store := &fakeStore{channel: testCh, due: []structs.OutboxNotification{outboxRow(3, time.Minute)}}
		d, _, _ := newTestDelivery(store, errDNS)
		d.processDue(context.Background())
		if len(store.rescheduled) != 1 || store.rescheduled[0].attempts != 4 || !store.rescheduled[0].next.Equal(testNow.Add(outboxDelay(4))) {
			t.Fatalf("rescheduled %+v", store.rescheduled)
		}
	})
	t.Run("the attempt budget ends the retrying", func(t *testing.T) {
		store := &fakeStore{channel: testCh, due: []structs.OutboxNotification{outboxRow(OUTBOX_MAX_ATTEMPTS-1, time.Minute)}}
		d, _, _ := newTestDelivery(store, errDNS)
		d.processDue(context.Background())
		if len(store.failed) != 1 || store.failed[0].attempts != OUTBOX_MAX_ATTEMPTS {
			t.Fatalf("failed %+v", store.failed)
		}
	})
	t.Run("the age budget ends the retrying", func(t *testing.T) {
		store := &fakeStore{channel: testCh, due: []structs.OutboxNotification{outboxRow(3, OUTBOX_MAX_AGE)}}
		d, _, _ := newTestDelivery(store, errDNS)
		d.processDue(context.Background())
		if len(store.failed) != 1 {
			t.Fatalf("failed %+v", store.failed)
		}
	})
	t.Run("a deleted channel fails the row without a send", func(t *testing.T) {
		store := &fakeStore{due: []structs.OutboxNotification{outboxRow(3, time.Minute)}}
		d, sends, _ := newTestDelivery(store)
		d.processDue(context.Background())
		if *sends != 0 || len(store.failed) != 1 {
			t.Fatalf("sends %d, failed %+v", *sends, store.failed)
		}
	})
	t.Run("a channel read error spends no attempt", func(t *testing.T) {
		store := &fakeStore{channelErr: errors.New("mariadb down"), due: []structs.OutboxNotification{outboxRow(5, time.Minute)}}
		d, sends, _ := newTestDelivery(store)
		d.processDue(context.Background())
		if *sends != 0 || len(store.rescheduled) != 1 || store.rescheduled[0].attempts != 5 {
			t.Fatalf("sends %d, rescheduled %+v", *sends, store.rescheduled)
		}
	})
	t.Run("a row another sender claimed is left alone", func(t *testing.T) {
		store := &fakeStore{channel: testCh, claimLost: true, due: []structs.OutboxNotification{outboxRow(3, time.Minute)}}
		d, sends, _ := newTestDelivery(store)
		d.processDue(context.Background())
		if *sends != 0 {
			t.Fatalf("sends %d: a lost claim must not send", *sends)
		}
	})
}
