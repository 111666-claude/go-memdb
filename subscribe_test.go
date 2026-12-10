// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: MPL-2.0

package memdb

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// subscribeSchema returns a schema with a hot "users" table (unique id and a
// non-unique string name index) plus two unrelated tables for scope tests.
func subscribeSchema() *DBSchema {
	return &DBSchema{
		Tables: map[string]*TableSchema{
			"users": {
				Name: "users",
				Indexes: map[string]*IndexSchema{
					"id": {
						Name:    "id",
						Unique:  true,
						Indexer: &StringFieldIndex{Field: "ID"},
					},
					"name": {
						Name:    "name",
						Indexer: &StringFieldIndex{Field: "Name"},
					},
				},
			},
			"orders": {
				Name: "orders",
				Indexes: map[string]*IndexSchema{
					"id": {
						Name:    "id",
						Unique:  true,
						Indexer: &StringFieldIndex{Field: "ID"},
					},
				},
			},
			"logs": {
				Name: "logs",
				Indexes: map[string]*IndexSchema{
					"id": {
						Name:    "id",
						Unique:  true,
						Indexer: &StringFieldIndex{Field: "ID"},
					},
				},
			},
		},
	}
}

type subUser struct {
	ID   string
	Name string
}

func newSubscribeDB(t *testing.T) *MemDB {
	t.Helper()
	db, err := NewMemDB(subscribeSchema())
	if err != nil {
		t.Fatalf("NewMemDB: %v", err)
	}
	return db
}

func commitSubUser(t *testing.T, db *MemDB, id, name string) {
	t.Helper()
	txn := db.Txn(true)
	if err := txn.Insert("users", &subUser{ID: id, Name: name}); err != nil {
		t.Fatalf("Insert users/%s: %v", id, err)
	}
	txn.Commit()
}

func commitSubOrder(t *testing.T, db *MemDB, id string) {
	t.Helper()
	txn := db.Txn(true)
	if err := txn.Insert("orders", &subUser{ID: id}); err != nil {
		t.Fatalf("Insert orders/%s: %v", id, err)
	}
	txn.Commit()
}

// waitForRevision reads notifications until one reports a revision >= want.
// It fails the test if the deadline passes first.
func waitForRevision(t *testing.T, ch <-chan Notification, want uint64, timeout time.Duration) Notification {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last Notification
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timed out waiting for revision %d; last notification: %+v", want, last)
		}
		select {
		case n, ok := <-ch:
			if !ok {
				t.Fatalf("notification channel closed before reaching revision %d; last: %+v", want, last)
			}
			last = n
			if n.Revision >= want {
				return n
			}
		case <-time.After(remaining):
			t.Fatalf("timed out waiting for revision %d; last notification: %+v", want, last)
		}
	}
}

// assertNoNotification fails if a notification arrives within wait.
func assertNoNotification(t *testing.T, ch <-chan Notification, wait time.Duration, context string) {
	t.Helper()
	select {
	case n, ok := <-ch:
		if ok {
			t.Fatalf("%s: unexpected notification %+v", context, n)
		}
		t.Fatalf("%s: notification channel was closed", context)
	case <-time.After(wait):
	}
}

const subscriptionRunFrame = "github.com/hashicorp/go-memdb.(*Subscription).run"

// countGoroutineFrames counts pump goroutine frames in the current goroutine
// profile.
func countGoroutineFrames(marker string) int {
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return bytes.Count(buf[:n], []byte(marker))
}

// waitForNoPumpGoroutines waits until every subscription pump has exited.
func waitForNoPumpGoroutines(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if got := countGoroutineFrames(subscriptionRunFrame); got == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("subscription pump goroutines still present: %d frames", countGoroutineFrames(subscriptionRunFrame))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func drainNotifications(ch <-chan Notification) []Notification {
	var out []Notification
	for {
		select {
		case n, ok := <-ch:
			if !ok {
				return out
			}
			out = append(out, n)
		default:
			return out
		}
	}
}

func TestSubscribe_Validation(t *testing.T) {
	db := newSubscribeDB(t)

	if _, err := db.SubscribeTable("nope"); err == nil {
		t.Fatal("expected error for unknown table")
	}
	if _, err := db.SubscribeTables(nil); err == nil {
		t.Fatal("expected error for empty table list")
	}
	if _, err := db.SubscribeTables([]string{"users", "nope"}); err == nil {
		t.Fatal("expected error for unknown table in multi-table scope")
	}
	if _, err := db.SubscribePrefix("nope", "id", ""); err == nil {
		t.Fatal("expected error for unknown prefix table")
	}
	if _, err := db.SubscribePrefix("users", "nope_index", ""); err == nil {
		t.Fatal("expected error for unknown prefix index")
	}

	// Valid forms, including the "_prefix" index suffix alias.
	for _, tc := range []struct {
		name string
		open func() (*Subscription, error)
	}{
		{"table", func() (*Subscription, error) { return db.SubscribeTable("users") }},
		{"subscribe alias", func() (*Subscription, error) { return db.Subscribe("users") }},
		{"tables", func() (*Subscription, error) { return db.SubscribeTables([]string{"users", "orders"}) }},
		{"prefix raw", func() (*Subscription, error) { return db.SubscribePrefix("users", "name", "pre") }},
		{"prefix suffix", func() (*Subscription, error) { return db.SubscribePrefix("users", "name_prefix", "pre") }},
		{"prefix empty", func() (*Subscription, error) { return db.SubscribePrefix("users", "id", "") }},
		{"nil option", func() (*Subscription, error) {
			return db.SubscribeTable("users", nil, WithCoalesceWindow(time.Millisecond))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := tc.open()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	}
	if got := db.subs.active.Load(); got != 0 {
		t.Fatalf("registry active subscriptions after close = %d, want 0", got)
	}
	waitForNoPumpGoroutines(t, time.Second)
}

func TestSubscribe_TableNotifications(t *testing.T) {
	db := newSubscribeDB(t)
	sub, err := db.SubscribeTable("users") // uncoalesced: one forward per commit
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	ch := sub.Updates()

	commitSubUser(t, db, "u1", "alice")
	n := waitForRevision(t, ch, 1, time.Second)
	if n.Table != "users" {
		t.Fatalf("Table = %q, want users", n.Table)
	}
	if n.Revision != 1 {
		t.Fatalf("Revision = %d, want 1", n.Revision)
	}

	// The notification is delivered after the root swap, so a fresh read
	// transaction must already observe the committed row.
	rtxn := db.Txn(false)
	raw, err := rtxn.First("users", "id", "u1")
	rtxn.Abort()
	if err != nil {
		t.Fatal(err)
	}
	if raw == nil || raw.(*subUser).Name != "alice" {
		t.Fatalf("committed row not visible after notification: %#v", raw)
	}

	commitSubUser(t, db, "u2", "bob")
	n = waitForRevision(t, ch, 2, time.Second)
	if n.Revision != 2 || n.Table != "users" {
		t.Fatalf("unexpected notification %+v", n)
	}

	// Close must close the Updates channel.
	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-ch; ok {
		t.Fatal("Updates channel should be closed after Close")
	}
}

func TestSubscribe_IgnoresAbortEmptyAndUnrelated(t *testing.T) {
	db := newSubscribeDB(t)
	sub, err := db.SubscribeTable("users")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	ch := sub.Updates()

	// An empty write transaction is still a commit for revision accounting
	// but must not notify a table subscription.
	empty := db.Txn(true)
	empty.Commit()
	if db.Revision() != 1 {
		t.Fatalf("revision after empty commit = %d, want 1", db.Revision())
	}
	assertNoNotification(t, ch, 60*time.Millisecond, "empty write txn")

	// An aborted transaction with a real insert must not notify and must
	// not advance the revision.
	aborted := db.Txn(true)
	if err := aborted.Insert("users", &subUser{ID: "aborted", Name: "nope"}); err != nil {
		t.Fatal(err)
	}
	aborted.Abort()
	if db.Revision() != 1 {
		t.Fatalf("revision after abort = %d, want 1", db.Revision())
	}
	assertNoNotification(t, ch, 60*time.Millisecond, "aborted txn")

	// A commit to an unrelated table must not notify the users scope.
	commitSubOrder(t, db, "o1")
	if db.Revision() != 2 {
		t.Fatalf("revision after order commit = %d, want 2", db.Revision())
	}
	assertNoNotification(t, ch, 60*time.Millisecond, "unrelated table commit")

	// The first real users commit reports the global revision (3), proving
	// that skipped commits do not cause the watermark to drift or reset.
	commitSubUser(t, db, "u1", "carol")
	n := waitForRevision(t, ch, 3, time.Second)
	if n.Revision != 3 {
		t.Fatalf("Revision = %d, want 3", n.Revision)
	}

	// The aborted row must not be visible.
	rtxn := db.Txn(false)
	raw, err := rtxn.First("users", "id", "aborted")
	rtxn.Abort()
	if err != nil {
		t.Fatal(err)
	}
	if raw != nil {
		t.Fatalf("aborted row is visible: %#v", raw)
	}
}

func TestSubscribe_PrefixScopes(t *testing.T) {
	t.Run("insert and update matching prefix", func(t *testing.T) {
		db := newSubscribeDB(t)
		sub, err := db.SubscribePrefix("users", "name", "pre")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub.Close() }()
		ch := sub.Updates()

		commitSubUser(t, db, "u1", "pre-alice")
		n := waitForRevision(t, ch, 1, time.Second)
		if n.Table != "users" {
			t.Fatalf("Table = %q", n.Table)
		}

		// A name outside the prefix must not notify.
		commitSubUser(t, db, "u2", "post-bob")
		assertNoNotification(t, ch, 80*time.Millisecond, "non-matching insert")

		// Updating the matching object under a still-matching name notifies.
		commitSubUser(t, db, "u1", "pre-alice-2")
		waitForRevision(t, ch, 3, time.Second)

		// Updating it to a non-matching name is a change to a matching index
		// key (the old key had the prefix), so it still notifies; the exact
		// key recording covers the deleted old index entry.
		commitSubUser(t, db, "u1", "renamed-away")
		waitForRevision(t, ch, 4, time.Second)
	})

	t.Run("delete precise", func(t *testing.T) {
		db := newSubscribeDB(t)
		sub, err := db.SubscribePrefix("users", "name", "pre")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub.Close() }()
		ch := sub.Updates()

		commitSubUser(t, db, "pre1", "pre-one")
		waitForRevision(t, ch, 1, time.Second)
		commitSubUser(t, db, "post1", "post-one")
		assertNoNotification(t, ch, 80*time.Millisecond, "non-matching insert")

		// Delete the non-matching object: no prefix notification.
		txn := db.Txn(true)
		if err := txn.Delete("users", &subUser{ID: "post1", Name: "post-one"}); err != nil {
			t.Fatal(err)
		}
		txn.Commit()
		assertNoNotification(t, ch, 80*time.Millisecond, "non-matching delete")

		// Delete the matching object: notification carries the final revision.
		txn = db.Txn(true)
		if err := txn.Delete("users", &subUser{ID: "pre1", Name: "pre-one"}); err != nil {
			t.Fatal(err)
		}
		txn.Commit()
		n := waitForRevision(t, ch, db.Revision(), time.Second)
		if n.Revision != db.Revision() {
			t.Fatalf("Revision %d != db revision %d", n.Revision, db.Revision())
		}
	})

	t.Run("delete prefix subtree overlap", func(t *testing.T) {
		db := newSubscribeDB(t)
		sub, err := db.SubscribePrefix("users", "name", "pre")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub.Close() }()
		ch := sub.Updates()

		commitSubUser(t, db, "p1", "pre-1")
		waitForRevision(t, ch, 1, time.Second)
		commitSubUser(t, db, "p2", "pre-2")
		waitForRevision(t, ch, 2, time.Second)
		commitSubUser(t, db, "q1", "zzz")
		assertNoNotification(t, ch, 80*time.Millisecond, "non-matching insert")

		txn := db.Txn(true)
		deleted, err := txn.DeletePrefix("users", "name_prefix", "pre-")
		if err != nil || !deleted {
			t.Fatalf("DeletePrefix pre-: deleted=%v err=%v", deleted, err)
		}
		txn.Commit()
		waitForRevision(t, ch, db.Revision(), time.Second)

		// Deleting an unrelated prefix must not notify.
		txn = db.Txn(true)
		deleted, err = txn.DeletePrefix("users", "name_prefix", "zzz")
		if err != nil || !deleted {
			t.Fatalf("DeletePrefix zzz: deleted=%v err=%v", deleted, err)
		}
		txn.Commit()
		assertNoNotification(t, ch, 80*time.Millisecond, "unrelated prefix delete")
	})

	t.Run("id prefix with underscore suffix and empty prefix", func(t *testing.T) {
		db := newSubscribeDB(t)
		sub, err := db.SubscribePrefix("users", "id_prefix", "u-")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub.Close() }()
		ch := sub.Updates()

		commitSubUser(t, db, "u-1", "a")
		waitForRevision(t, ch, 1, time.Second)
		commitSubUser(t, db, "x-1", "b")
		assertNoNotification(t, ch, 80*time.Millisecond, "id prefix mismatch")

		txn := db.Txn(true)
		deleted, err := txn.DeletePrefix("users", "id_prefix", "u-")
		if err != nil || !deleted {
			t.Fatalf("DeletePrefix id u-: %v %v", deleted, err)
		}
		txn.Commit()
		waitForRevision(t, ch, db.Revision(), time.Second)

		// Empty prefix matches every key of the index.
		all, err := db.SubscribePrefix("users", "id", "")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = all.Close() }()
		commitSubUser(t, db, "any-id", "c")
		waitForRevision(t, all.Updates(), db.Revision(), time.Second)
	})
}

// TestSubscribe_PrefixDeleteNonMatchingCommit documents the correct
// expectation for the intermediate subtest that used a blocking wait.
func TestSubscribe_PrefixNoNotificationOnNonMatchingInsert(t *testing.T) {
	db := newSubscribeDB(t)
	sub, err := db.SubscribePrefix("users", "name", "pre")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	ch := sub.Updates()

	commitSubUser(t, db, "u1", "pre-one")
	waitForRevision(t, ch, 1, time.Second)
	drainNotifications(ch)

	commitSubUser(t, db, "u2", "post-two")
	assertNoNotification(t, ch, 100*time.Millisecond, "non-matching insert")
}

func TestSubscribe_MultiTableScope(t *testing.T) {
	db := newSubscribeDB(t)
	sub, err := db.SubscribeTables([]string{"users", "orders"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()
	ch := sub.Updates()

	commitSubUser(t, db, "u1", "a")
	n := waitForRevision(t, ch, 1, time.Second)
	if n.Table != "users" {
		t.Fatalf("Table = %q, want users", n.Table)
	}

	commitSubOrder(t, db, "o1")
	n = waitForRevision(t, ch, 2, time.Second)
	if n.Table != "orders" {
		t.Fatalf("Table = %q, want orders", n.Table)
	}

	// A commit to a table outside the multi-table scope is silent.
	logTxn := db.Txn(true)
	if err := logTxn.Insert("logs", &subUser{ID: "l1"}); err != nil {
		t.Fatal(err)
	}
	logTxn.Commit()
	assertNoNotification(t, ch, 80*time.Millisecond, "out-of-scope table")
}

func TestSubscribe_CoalescingWindow(t *testing.T) {
	t.Run("burst collapses to latest revision", func(t *testing.T) {
		db := newSubscribeDB(t)
		const commits = 200
		sub, err := db.SubscribeTable("users",
			WithCoalesceWindow(20*time.Millisecond),
			WithSubscribeBuffer(4096),
		)
		if err != nil {
			t.Fatal(err)
		}

		var mu sync.Mutex
		var got []Notification
		readerDone := make(chan struct{})
		go func() {
			defer close(readerDone)
			for n := range sub.Updates() {
				mu.Lock()
				got = append(got, n)
				mu.Unlock()
			}
		}()

		for i := 0; i < commits; i++ {
			commitSubUser(t, db, fmt.Sprintf("u%04d", i), "burst")
		}
		finalRev := db.Revision()

		// Wait for the coalesced stream to reach the final revision.
		deadline := time.Now().Add(5 * time.Second)
		for {
			mu.Lock()
			last := uint64(0)
			if len(got) > 0 {
				last = got[len(got)-1].Revision
			}
			mu.Unlock()
			if last == finalRev {
				break
			}
			if time.Now().After(deadline) {
				mu.Lock()
				t.Fatalf("never reached final revision %d; got %d notifications, last=%+v", finalRev, len(got), got)
			}
			time.Sleep(5 * time.Millisecond)
		}

		mu.Lock()
		count := len(got)
		last := got[count-1]
		// Revisions must be strictly increasing across delivered notifications.
		for i := 1; i < count; i++ {
			if got[i].Revision <= got[i-1].Revision {
				mu.Unlock()
				t.Fatalf("non-increasing revisions at %d: %+v after %+v", i, got[i], got[i-1])
			}
		}
		mu.Unlock()

		if count >= commits {
			t.Fatalf("coalescing had no effect: %d notifications for %d commits", count, commits)
		}
		if last.Revision != finalRev {
			t.Fatalf("final revision lost: last=%d want %d", last.Revision, finalRev)
		}
		t.Logf("coalesced %d commits into %d notifications (last revision %d)", commits, count, last.Revision)

		// Rebuilding the query from the final watermark observes the final row.
		rtxn := db.Txn(false)
		raw, err := rtxn.First("users", "id", fmt.Sprintf("u%04d", commits-1))
		rtxn.Abort()
		if err != nil {
			t.Fatal(err)
		}
		if raw == nil {
			t.Fatal("final committed row missing after coalesced wake-up")
		}

		if err := sub.Close(); err != nil {
			t.Fatal(err)
		}
		<-readerDone
	})

	t.Run("commits across windows are not dropped", func(t *testing.T) {
		db := newSubscribeDB(t)
		sub, err := db.SubscribeTable("users", WithCoalesceWindow(10*time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sub.Close() }()
		ch := sub.Updates()

		commitSubUser(t, db, "a", "1")
		waitForRevision(t, ch, 1, time.Second)

		// Let the window boundary pass so the next commit lands in a fresh window.
		time.Sleep(35 * time.Millisecond)
		commitSubUser(t, db, "b", "2")
		n := waitForRevision(t, ch, 2, time.Second)
		if n.Revision != 2 {
			t.Fatalf("second-window notification revision = %d, want 2", n.Revision)
		}
	})
}

func TestSubscribe_LifecycleCancelAndLeak(t *testing.T) {
	t.Run("close many subscriptions", func(t *testing.T) {
		db := newSubscribeDB(t)
		const n = 200
		subs := make([]*Subscription, n)
		for i := 0; i < n; i++ {
			s, err := db.SubscribeTable("users", WithCoalesceWindow(5*time.Millisecond))
			if err != nil {
				t.Fatal(err)
			}
			subs[i] = s
		}
		if got := db.subs.active.Load(); got != n {
			t.Fatalf("active = %d, want %d", got, n)
		}
		for _, s := range subs {
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		}
		if got := db.subs.active.Load(); got != 0 {
			t.Fatalf("active after close = %d, want 0", got)
		}
		waitForNoPumpGoroutines(t, 2*time.Second)
	})

	t.Run("context cancellation closes channel and goroutine", func(t *testing.T) {
		db := newSubscribeDB(t)
		ctx, cancel := context.WithCancel(context.Background())
		sub, err := db.SubscribeTable("users",
			WithSubscribeContext(ctx),
			WithCoalesceWindow(time.Hour), // keep the ticker idle
		)
		if err != nil {
			t.Fatal(err)
		}
		ch := sub.Updates()
		readerDone := make(chan struct{})
		go func() {
			for range ch {
			}
			close(readerDone)
		}()

		cancel()
		select {
		case <-readerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("Updates channel was not closed after context cancellation")
		}
		if got := db.subs.active.Load(); got != 0 {
			t.Fatalf("active after ctx cancel = %d, want 0", got)
		}
		waitForNoPumpGoroutines(t, 2*time.Second)

		// Closing an already context-cancelled subscription is safe.
		if err := sub.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})

	t.Run("close unblocks stalled consumer pump", func(t *testing.T) {
		db := newSubscribeDB(t)
		// Unbuffered channel and no reader: the pump blocks on delivery after
		// the first commit. Close must cancel that send and return.
		sub, err := db.SubscribeTable("users", WithSubscribeBuffer(0))
		if err != nil {
			t.Fatal(err)
		}
		commitSubUser(t, db, "stall", "x")

		closed := make(chan struct{})
		go func() {
			_ = sub.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("Close deadlocked against a stalled notification send")
		}
		waitForNoPumpGoroutines(t, 2*time.Second)
	})

	t.Run("double close is safe", func(t *testing.T) {
		db := newSubscribeDB(t)
		sub, err := db.SubscribeTable("users")
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.Close(); err != nil {
			t.Fatal(err)
		}
		if err := sub.Close(); err != nil {
			t.Fatalf("double Close: %v", err)
		}
	})
}

func TestSubscribe_ConcurrentCommits(t *testing.T) {
	db := newSubscribeDB(t)
	const nSubs = 10
	const writers = 8
	const perWriter = 200

	var counts [nSubs]atomic.Int64
	var lastRev [nSubs]atomic.Uint64
	var readerWG sync.WaitGroup
	subs := make([]*Subscription, nSubs)

	for i := 0; i < nSubs; i++ {
		s, err := db.SubscribeTable("users",
			WithCoalesceWindow(5*time.Millisecond),
			WithSubscribeBuffer(4096),
		)
		if err != nil {
			t.Fatal(err)
		}
		subs[i] = s
		readerWG.Add(1)
		go func(i int, ch <-chan Notification) {
			defer readerWG.Done()
			for n := range ch {
				counts[i].Add(1)
				lastRev[i].Store(n.Revision)
			}
		}(i, s.Updates())
	}

	var writerWG sync.WaitGroup
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(w int) {
			defer writerWG.Done()
			for i := 0; i < perWriter; i++ {
				txn := db.Txn(true)
				err := txn.Insert("users", &subUser{
					ID:   fmt.Sprintf("w%d-u%d", w, i),
					Name: "concurrent",
				})
				if err != nil {
					t.Errorf("concurrent insert w=%d i=%d: %v", w, i, err)
					txn.Abort()
					return
				}
				txn.Commit()
			}
		}(w)
	}
	writerWG.Wait()

	finalRev := db.Revision()
	if want := uint64(writers * perWriter); finalRev != want {
		t.Fatalf("final revision = %d, want %d", finalRev, want)
	}

	deadline := time.Now().Add(5 * time.Second)
	for i := 0; i < nSubs; i++ {
		for lastRev[i].Load() != finalRev {
			if time.Now().After(deadline) {
				t.Fatalf("sub %d stalled at revision %d (count=%d), want %d",
					i, lastRev[i].Load(), counts[i].Load(), finalRev)
			}
			time.Sleep(time.Millisecond)
		}
		t.Logf("sub %d: %d coalesced notifications, final rev %d", i, counts[i].Load(), finalRev)
	}

	for _, s := range subs {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	readerWG.Wait()
	waitForNoPumpGoroutines(t, 2*time.Second)
}

// TestSubscribe_ConcurrentLifecycle churns subscriptions (create, short hold,
// Close) while writers commit concurrently. It exercises the copy-on-write
// registry snapshots, the active counter and pump teardown under contention;
// run under -race to validate the synchronization.
func TestSubscribe_ConcurrentLifecycle(t *testing.T) {
	db := newSubscribeDB(t)
	stop := make(chan struct{})
	var wg sync.WaitGroup

	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				txn := db.Txn(true)
				if err := txn.Insert("users", &subUser{
					ID:   fmt.Sprintf("w%d-%d", w, i),
					Name: fmt.Sprintf("pre-%d", i%50),
				}); err != nil {
					t.Errorf("writer insert: %v", err)
					txn.Abort()
					return
				}
				txn.Commit()
			}
		}(w)
	}

	for c := 0; c < 8; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}

				var (
					s   *Subscription
					err error
				)
				if c%2 == 0 {
					s, err = db.SubscribeTable("users",
						WithCoalesceWindow(2*time.Millisecond),
						WithSubscribeBuffer(64),
					)
				} else {
					s, err = db.SubscribePrefix("users", "name",
						fmt.Sprintf("pre-%d", c%50),
						WithCoalesceWindow(2*time.Millisecond),
						WithSubscribeBuffer(64),
					)
				}
				if err != nil {
					t.Errorf("subscribe churn %d: %v", c, err)
					return
				}

				// A consumer that drains in the background so delivery never
				// backs up; Close still closes the channel and ends the reader.
				readerDone := make(chan struct{})
				go func(ch <-chan Notification) {
					for range ch {
					}
					close(readerDone)
				}(s.Updates())

				time.Sleep(time.Duration(c%5) * time.Millisecond)
				if err := s.Close(); err != nil {
					t.Errorf("close churn %d: %v", c, err)
				}
				select {
				case <-readerDone:
				case <-time.After(2 * time.Second):
					t.Errorf("reader did not stop after Close for churn %d", c)
				}
			}
		}(c)
	}

	time.Sleep(500 * time.Millisecond)
	close(stop)
	wg.Wait()

	if got := db.subs.active.Load(); got != 0 {
		t.Fatalf("registry active subscriptions after churn = %d, want 0", got)
	}
	waitForNoPumpGoroutines(t, 3*time.Second)
}

// TestSubscribe_LegacyWatchCoexists ensures the new subscription path does
// not change the behavior of the existing one-shot Watch API.
func TestSubscribe_LegacyWatchCoexists(t *testing.T) {
	db, err := NewMemDB(testValidSchema())
	if err != nil {
		t.Fatal(err)
	}

	sub, err := db.SubscribeTable("main", WithCoalesceWindow(5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Close() }()

	obj := testObj()
	txn := db.Txn(true)
	if err := txn.Insert("main", obj); err != nil {
		t.Fatal(err)
	}
	txn.Commit()

	rtxn := db.Txn(false)
	watch, raw, err := rtxn.FirstWatch("main", "id", obj.ID)
	rtxn.Abort()
	if err != nil {
		t.Fatal(err)
	}
	if raw == nil {
		t.Fatal("expected watched object")
	}

	// Update the object with a fresh copy, as required by MemDB semantics.
	updated := *obj
	updated.Foo = "changed"
	txn = db.Txn(true)
	if err := txn.Insert("main", &updated); err != nil {
		t.Fatal(err)
	}
	txn.Commit()

	select {
	case <-watch:
	case <-time.After(2 * time.Second):
		t.Fatal("legacy FirstWatch channel did not fire after update")
	}

	// The new-style subscription must independently report the commit.
	n := waitForRevision(t, sub.Updates(), db.Revision(), 2*time.Second)
	if n.Table != "main" {
		t.Fatalf("new subscription Table = %q, want main", n.Table)
	}
}

// ---------------------------------------------------------------------------
// Acceptance criterion 2: 100k commits / 100 subscribers / 10ms window.
// ---------------------------------------------------------------------------

type scaleUser struct {
	ID   string
	Name string
}

func scaleSchema() *DBSchema {
	return &DBSchema{
		Tables: map[string]*TableSchema{
			"users": {
				Name: "users",
				Indexes: map[string]*IndexSchema{
					"id": {
						Name:    "id",
						Unique:  true,
						Indexer: &StringFieldIndex{Field: "ID"},
					},
					"name": {
						Name:    "name",
						Indexer: &StringFieldIndex{Field: "Name"},
					},
				},
			},
		},
	}
}

func newScaleDB(t testing.TB) *MemDB {
	t.Helper()
	db, err := NewMemDB(scaleSchema())
	if err != nil {
		t.Fatalf("NewMemDB: %v", err)
	}
	return db
}

// runScaleCommits performs n tight-loop insert commits against the users
// table, mirroring the high-frequency update scenario in the acceptance
// criteria.
func runScaleCommits(t testing.TB, db *MemDB, n int) time.Duration {
	t.Helper()
	start := time.Now()
	for i := 0; i < n; i++ {
		txn := db.Txn(true)
		err := txn.Insert("users", &scaleUser{
			ID:   strconv.Itoa(i),
			Name: "pre-" + strconv.Itoa(i%1000),
		})
		if err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
		txn.Commit()
	}
	return time.Since(start)
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

// scaleRunResult holds the metrics of one acceptance-scale run.
type scaleRunResult struct {
	duration   time.Duration
	maxCount   int64
	totalCount int64
}

// runSubscribedScale executes one full 100k-commit / 100-subscriber /
// 10ms-window scenario and waits for every subscriber to reach the final
// revision. It cleans up all subscriptions and pump goroutines before
// returning.
func runSubscribedScale(t *testing.T, commits, subscribers int, window time.Duration) scaleRunResult {
	t.Helper()
	db := newScaleDB(t)
	var counts [100]atomic.Int64
	var lastRev [100]atomic.Uint64
	if subscribers > len(counts) {
		t.Fatalf("test helper array too small for %d subscribers", subscribers)
	}
	var readerWG sync.WaitGroup
	subs := make([]*Subscription, subscribers)

	for i := 0; i < subscribers; i++ {
		s, err := db.SubscribeTable("users",
			WithCoalesceWindow(window),
			WithSubscribeBuffer(4096),
		)
		if err != nil {
			t.Fatalf("SubscribeTable %d: %v", i, err)
		}
		subs[i] = s
		readerWG.Add(1)
		go func(i int, ch <-chan Notification) {
			defer readerWG.Done()
			for n := range ch {
				counts[i].Add(1)
				lastRev[i].Store(n.Revision)
			}
		}(i, s.Updates())
	}

	duration := runScaleCommits(t, db, commits)
	finalRev := db.Revision()
	if finalRev != uint64(commits) {
		t.Fatalf("final revision = %d, want %d", finalRev, commits)
	}

	// Every subscriber must converge on the final revision: coalescing may
	// drop intermediate revisions but never the latest one.
	deadline := time.Now().Add(10 * time.Second)
	var maxCount, totalCount int64
	for i := 0; i < subscribers; i++ {
		for lastRev[i].Load() != finalRev {
			if time.Now().After(deadline) {
				t.Fatalf("subscriber %d did not reach final revision %d: last=%d count=%d",
					i, finalRev, lastRev[i].Load(), counts[i].Load())
			}
			time.Sleep(time.Millisecond)
		}
		c := counts[i].Load()
		totalCount += c
		if c > maxCount {
			maxCount = c
		}
	}

	for _, s := range subs {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	readerWG.Wait()
	waitForNoPumpGoroutines(t, 3*time.Second)

	return scaleRunResult{duration: duration, maxCount: maxCount, totalCount: totalCount}
}

// TestSubscribe_AcceptanceScale verifies the quantitative acceptance bar:
// 100k commits with 100 subscribers on a 10ms coalescing window produce no
// more than 1000 notifications per subscriber and commit throughput stays at
// or above 85% of the no-subscription baseline. Best-of-two runs on both
// sides smooth scheduler noise on shared machines. It also re-checks the
// final revision watermark and goroutine cleanup at scale.
func TestSubscribe_AcceptanceScale(t *testing.T) {
	const commits = 100000
	const subscribers = 100
	const window = 10 * time.Millisecond

	// Baseline throughput with no subscriptions. Best of two runs.
	baseDur := minDuration(
		func() time.Duration { db := newScaleDB(t); return runScaleCommits(t, db, commits) }(),
		func() time.Duration { db := newScaleDB(t); return runScaleCommits(t, db, commits) }(),
	)

	// Two subscribed runs; the gate compares the best (least noisy) run.
	run1 := runSubscribedScale(t, commits, subscribers, window)
	run2 := runSubscribedScale(t, commits, subscribers, window)
	subDur := minDuration(run1.duration, run2.duration)
	maxCount := run1.maxCount
	if run2.maxCount > maxCount {
		maxCount = run2.maxCount
	}

	ratio := float64(baseDur) / float64(subDur)
	t.Logf("acceptance scale: commits=%d subscribers=%d window=%s "+
		"baselineBest=%s subRun1=%s(max=%d,total=%d) subRun2=%s(max=%d,total=%d) "+
		"throughputRatio=%.3f",
		commits, subscribers, window, baseDur,
		run1.duration, run1.maxCount, run1.totalCount,
		run2.duration, run2.maxCount, run2.totalCount, ratio)

	for _, run := range []scaleRunResult{run1, run2} {
		if run.maxCount > 1000 {
			t.Fatalf("notification bound violated: max %d notifications per subscriber > 1000", run.maxCount)
		}
	}
	if ratio < 0.85 {
		t.Fatalf("throughput ratio %.3f below 0.85 baseline (baseline=%s subscribedBest=%s)",
			ratio, baseDur, subDur)
	}
}

// BenchmarkMemDBCommitBaseline measures raw commit throughput with no
// subscriptions attached.
func BenchmarkMemDBCommitBaseline(b *testing.B) {
	db := newScaleDB(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txn := db.Txn(true)
		if err := txn.Insert("users", &scaleUser{ID: strconv.Itoa(i), Name: "n"}); err != nil {
			b.Fatal(err)
		}
		txn.Commit()
	}
}

// BenchmarkMemDBCommitWith100Subscribers measures commit throughput with 100
// coalesced (10ms window) table subscribers and draining consumers.
func BenchmarkMemDBCommitWith100Subscribers(b *testing.B) {
	db := newScaleDB(b)
	const nSubs = 100
	var readerWG sync.WaitGroup
	subs := make([]*Subscription, nSubs)
	for i := 0; i < nSubs; i++ {
		s, err := db.SubscribeTable("users",
			WithCoalesceWindow(10*time.Millisecond),
			WithSubscribeBuffer(1024),
		)
		if err != nil {
			b.Fatal(err)
		}
		subs[i] = s
		readerWG.Add(1)
		go func(ch <-chan Notification) {
			defer readerWG.Done()
			for range ch {
			}
		}(s.Updates())
	}
	b.Cleanup(func() {
		for _, s := range subs {
			_ = s.Close()
		}
		readerWG.Wait()
	})

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		txn := db.Txn(true)
		if err := txn.Insert("users", &scaleUser{ID: strconv.Itoa(i), Name: "n"}); err != nil {
			b.Fatal(err)
		}
		txn.Commit()
	}
}

// BenchmarkSubscribeAcceptanceScale runs the exact acceptance workload
// (100k commits, 100 subscribers, 10ms window) as a single measured op. Run
// with -bench=BenchmarkSubscribeAcceptanceScale -benchtime=1x.
func BenchmarkSubscribeAcceptanceScale(b *testing.B) {
	for n := 0; n < b.N; n++ {
		db := newScaleDB(b)
		const commits = 100000
		const subscribers = 100
		var counts [subscribers]atomic.Int64
		var readerWG sync.WaitGroup
		subs := make([]*Subscription, subscribers)
		for i := 0; i < subscribers; i++ {
			s, err := db.SubscribeTable("users",
				WithCoalesceWindow(10*time.Millisecond),
				WithSubscribeBuffer(4096),
			)
			if err != nil {
				b.Fatal(err)
			}
			subs[i] = s
			readerWG.Add(1)
			go func(i int, ch <-chan Notification) {
				defer readerWG.Done()
				for range ch {
					counts[i].Add(1)
				}
			}(i, s.Updates())
		}

		start := time.Now()
		for i := 0; i < commits; i++ {
			txn := db.Txn(true)
			if err := txn.Insert("users", &scaleUser{ID: strconv.Itoa(i), Name: "pre"}); err != nil {
				b.Fatal(err)
			}
			txn.Commit()
		}
		commitDur := time.Since(start)

		// Wait long enough for the 10ms windows covering the tail commits to
		// flush, then collect per-subscriber counts.
		time.Sleep(150 * time.Millisecond)

		var maxCount int64
		for i := 0; i < subscribers; i++ {
			if c := counts[i].Load(); c > maxCount {
				maxCount = c
			}
		}
		b.ReportMetric(float64(maxCount), "max_notifs_per_sub")
		b.ReportMetric(float64(commits)/commitDur.Seconds(), "commits_per_sec")

		for _, s := range subs {
			_ = s.Close()
		}
		readerWG.Wait()
	}
}
