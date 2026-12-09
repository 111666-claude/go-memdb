// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package memdb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"runtime/debug"
	"testing"
	"time"
)

// diffTestSchema returns a schema with two tables, one of them carrying
// secondary and multi-value indexes so the merge is exercised against a
// multi-index table.
func diffTestSchema() *DBSchema {
	return &DBSchema{
		Tables: map[string]*TableSchema{
			"main": {
				Name: "main",
				Indexes: map[string]*IndexSchema{
					"id": {
						Name:    "id",
						Unique:  true,
						Indexer: &StringFieldIndex{Field: "ID"},
					},
					"foo": {
						Name:         "foo",
						AllowMissing: true,
						Indexer:      &StringFieldIndex{Field: "Foo"},
					},
					"qux": {
						Name:         "qux",
						AllowMissing: true,
						Indexer:      &StringSliceFieldIndex{Field: "Qux"},
					},
				},
			},
			"other": {
				Name: "other",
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

// fataler is satisfied by both *testing.T and *testing.B.
type fataler interface {
	Helper()
	Fatalf(format string, args ...interface{})
}

func mustInsert(t fataler, txn *Txn, table string, obj *TestObject) {
	t.Helper()
	if err := txn.Insert(table, obj); err != nil {
		t.Fatalf("insert %s/%s: %v", table, obj.ID, err)
	}
}

// collectDiffs drains an iterator and fails the test if the context reports
// an error.
func collectDiffs(t *testing.T, iter SnapshotDiffIterator) []*Diff {
	t.Helper()
	var got []*Diff
	for {
		d := iter.Next()
		if d == nil {
			break
		}
		got = append(got, d)
	}
	if err := iter.Close(); err != nil {
		t.Fatalf("unexpected iterator error: %v", err)
	}
	return got
}

func diffByKey(diffs []*Diff) map[string]*Diff {
	m := make(map[string]*Diff, len(diffs))
	for _, d := range diffs {
		m[d.Table+"/"+string(d.PrimaryKey)] = d
	}
	return m
}

// TestSnapshotDiff_IdenticalSnapshots verifies that identical snapshots
// produce no differences.
func TestSnapshotDiff_IdenticalSnapshots(t *testing.T) {
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	txn := db.Txn(true)
	mustInsert(t, txn, "main", &TestObject{ID: "a", Foo: "1", Qux: []string{"x"}})
	mustInsert(t, txn, "main", &TestObject{ID: "b", Foo: "2", Qux: []string{"y", "z"}})
	mustInsert(t, txn, "other", &TestObject{ID: "c"})
	txn.Commit()

	before := db.Snapshot()
	after := db.Snapshot()

	iter, err := SnapshotDiff(context.Background(), before, after)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if diffs := collectDiffs(t, iter); len(diffs) != 0 {
		t.Fatalf("expected no diffs, got %d: %#v", len(diffs), diffs)
	}
}

// TestSnapshotDiff_AllChangeTypes verifies inserts, updates and deletes are
// each reported exactly once per primary key, with values sourced from the
// respective snapshots, while unchanged rows are skipped.
func TestSnapshotDiff_AllChangeTypes(t *testing.T) {
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	// Unchanged rows, retained by reference so the assertions below can
	// verify the exact objects surfaced by the iterator.
	unchanged := map[string]*TestObject{
		"main/u1": {ID: "u1", Foo: "same", Qux: []string{"q"}},
		"main/u2": {ID: "u2", Foo: "same", Qux: []string{"q"}},
	}

	// Rows that will be deleted after the before snapshot is taken.
	deleted := map[string]*TestObject{
		"main/del1": {ID: "del1", Foo: "gone", Qux: []string{"d"}},
		"main/del2": {ID: "del2", Foo: "gone"},
	}

	// Rows that will be updated after the before snapshot is taken.
	updatedBefore := map[string]*TestObject{
		"main/upd1": {ID: "upd1", Foo: "old", Qux: []string{"old1", "old2"}},
		"main/upd2": {ID: "upd2", Foo: "old"},
	}

	// Rows inserted only after the before snapshot is taken.
	inserted := map[string]*TestObject{
		"main/ins1": {ID: "ins1", Foo: "new", Qux: []string{"i"}},
		"main/ins2": {ID: "ins2", Foo: "new"},
	}

	txn := db.Txn(true)
	for _, obj := range unchanged {
		mustInsert(t, txn, "main", obj)
	}
	for _, obj := range deleted {
		mustInsert(t, txn, "main", obj)
	}
	for _, obj := range updatedBefore {
		mustInsert(t, txn, "main", obj)
	}
	mustInsert(t, txn, "other", &TestObject{ID: "o-del"})
	txn.Commit()

	before := db.Snapshot()

	// Apply every kind of change.
	txn = db.Txn(true)
	for _, obj := range deleted {
		if err := txn.Delete("main", obj); err != nil {
			t.Fatalf("delete: %v", err)
		}
	}
	updatedAfter := map[string]*TestObject{
		"main/upd1": {ID: "upd1", Foo: "new", Qux: []string{"new1"}},
		"main/upd2": {ID: "upd2", Foo: "new", Bar: 7},
	}
	for _, obj := range updatedAfter {
		mustInsert(t, txn, "main", obj)
	}
	for _, obj := range inserted {
		mustInsert(t, txn, "main", obj)
	}
	if err := txn.Delete("other", &TestObject{ID: "o-del"}); err != nil {
		t.Fatalf("delete other: %v", err)
	}
	mustInsert(t, txn, "other", &TestObject{ID: "o-ins"})
	txn.Commit()

	after := db.Snapshot()

	iter, err := SnapshotDiff(context.Background(), before, after)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	got := collectDiffs(t, iter)

	// 6 main-table changes + 2 other-table changes.
	wantCount := len(deleted) + len(inserted) + len(updatedBefore) + 2
	if len(got) != wantCount {
		t.Fatalf("expected %d diffs, got %d: %#v", wantCount, len(got), got)
	}

	// Every primary key is reported exactly once.
	seen := make(map[string]int, len(got))
	for _, d := range got {
		seen[d.Table+"/"+string(d.PrimaryKey)]++
	}
	for key, n := range seen {
		if n != 1 {
			t.Fatalf("primary key %q reported %d times, want 1", key, n)
		}
	}

	byKey := diffByKey(got)

	for id, obj := range inserted {
		d, ok := byKey[id+"\x00"]
		if !ok {
			t.Fatalf("missing insert for %q", id)
		}
		if d.Type != DiffInsert || d.Before != nil || d.After != obj {
			t.Fatalf("bad insert diff for %q: %#v", id, d)
		}
	}
	for id, obj := range deleted {
		d, ok := byKey[id+"\x00"]
		if !ok {
			t.Fatalf("missing delete for %q", id)
		}
		if d.Type != DiffDelete || d.Before != obj || d.After != nil {
			t.Fatalf("bad delete diff for %q: %#v", id, d)
		}
	}
	for id, bObj := range updatedBefore {
		d, ok := byKey[id+"\x00"]
		if !ok {
			t.Fatalf("missing update for %q", id)
		}
		aObj := updatedAfter[id]
		if d.Type != DiffUpdate || d.Before != bObj || d.After != aObj {
			t.Fatalf("bad update diff for %q: %#v", id, d)
		}
		if reflect.DeepEqual(d.Before, d.After) {
			t.Fatalf("update diff for %q holds equal objects", id)
		}
	}
	for id := range unchanged {
		if _, ok := byKey[id+"\x00"]; ok {
			t.Fatalf("unchanged row %q was reported as a diff", id)
		}
	}

	// Diffs must be ordered by table then primary key.
	for i := 1; i < len(got); i++ {
		prev, cur := got[i-1], got[i]
		if prev.Table > cur.Table ||
			(prev.Table == cur.Table && string(prev.PrimaryKey) >= string(cur.PrimaryKey)) {
			t.Fatalf("diffs not ordered by table then primary key at %d: %q before %q",
				i, prev.Table+"/"+string(prev.PrimaryKey), cur.Table+"/"+string(cur.PrimaryKey))
		}
	}
}

// TestSnapshotDiff_DeleteThenReinsert verifies that a primary key deleted and
// re-created with a new object in the after snapshot is a single update whose
// values come from the respective snapshots.
func TestSnapshotDiff_DeleteThenReinsert(t *testing.T) {
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	oldObj := &TestObject{ID: "reborn", Foo: "old", Qux: []string{"a"}}
	newObj := &TestObject{ID: "reborn", Foo: "new", Qux: []string{"b"}}

	txn := db.Txn(true)
	mustInsert(t, txn, "main", oldObj)
	txn.Commit()

	before := db.Snapshot()

	// Delete the row, then re-create it with a new object under the same key.
	txn = db.Txn(true)
	if err := txn.Delete("main", oldObj); err != nil {
		t.Fatalf("delete: %v", err)
	}
	mustInsert(t, txn, "main", newObj)
	txn.Commit()

	iter, err := SnapshotDiff(context.Background(), before, db.Snapshot())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	got := collectDiffs(t, iter)
	if len(got) != 1 {
		t.Fatalf("expected exactly one diff, got %d: %#v", len(got), got)
	}
	d := got[0]
	if d.Type != DiffUpdate || d.Before != oldObj || d.After != newObj {
		t.Fatalf("expected a single update old->new, got %#v", d)
	}
	if string(d.PrimaryKey) != "reborn\x00" {
		t.Fatalf("bad primary key: %q", d.PrimaryKey)
	}
}

// TestSnapshotDiff_AbortedTransaction verifies that an aborted write
// transaction leaves no trace in any snapshot diff.
func TestSnapshotDiff_AbortedTransaction(t *testing.T) {
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	empty, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	txn := db.Txn(true)
	mustInsert(t, txn, "main", &TestObject{ID: "a"})
	mustInsert(t, txn, "main", &TestObject{ID: "b"})
	if err := txn.Delete("main", &TestObject{ID: "a"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	txn.Abort()

	iter, err := SnapshotDiff(context.Background(), empty.Snapshot(), db.Snapshot())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if diffs := collectDiffs(t, iter); len(diffs) != 0 {
		t.Fatalf("aborted transaction leaked into snapshot: %#v", diffs)
	}

	// A read-only transaction abort is a no-op and must not break anything.
	readTxn := db.Txn(false)
	readTxn.Abort()
}

// TestSnapshotDiff_Cancellation verifies a context cancelled mid-iteration
// stops the iterator and that the error surfaces through Close, as well as
// the pre-cancelled case.
func TestSnapshotDiff_Cancellation(t *testing.T) {
	const rows = 256
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	txn := db.Txn(true)
	for i := 0; i < rows; i++ {
		id := fmt.Sprintf("row-%04d", i)
		mustInsert(t, txn, "main", &TestObject{ID: id, Foo: "old"})
	}
	txn.Commit()

	before := db.Snapshot()

	txn = db.Txn(true)
	for i := 0; i < rows; i++ {
		id := fmt.Sprintf("row-%04d", i)
		mustInsert(t, txn, "main", &TestObject{ID: id, Foo: "new"})
	}
	txn.Commit()
	after := db.Snapshot()

	ctx, cancel := context.WithCancel(context.Background())
	iter, err := SnapshotDiff(ctx, before, after)
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	consumed := 0
	for consumed < 5 {
		if d := iter.Next(); d == nil {
			t.Fatalf("iterator ended before cancellation")
		}
		consumed++
	}
	cancel()

	if d := iter.Next(); d != nil {
		t.Fatalf("expected nil after cancellation")
	}
	if err := iter.Close(); err != context.Canceled {
		t.Fatalf("expected context.Canceled from Close, got %v", err)
	}
	// Close is idempotent.
	if err := iter.Close(); err != context.Canceled {
		t.Fatalf("repeated Close changed the error: %v", err)
	}

	// A context already cancelled before the iterator is created fails fast.
	if _, err := SnapshotDiff(ctx, before, after); err != context.Canceled {
		t.Fatalf("expected constructor to fail with context.Canceled, got %v", err)
	}
}

// TestSnapshotDiff_InvalidInputs covers the constructor's validation.
func TestSnapshotDiff_InvalidInputs(t *testing.T) {
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	snap := db.Snapshot()

	if _, err := SnapshotDiff(nil, snap, snap); !errors.Is(err, ErrNilDiffContext) {
		t.Fatalf("expected ErrNilDiffContext, got %v", err)
	}
	if _, err := SnapshotDiff(context.Background(), nil, snap); !errors.Is(err, ErrNilSnapshot) {
		t.Fatalf("expected ErrNilSnapshot, got %v", err)
	}
	if _, err := SnapshotDiff(context.Background(), snap, nil); !errors.Is(err, ErrNilSnapshot) {
		t.Fatalf("expected ErrNilSnapshot, got %v", err)
	}

	otherSchema := &DBSchema{
		Tables: map[string]*TableSchema{
			"main": {
				Name: "main",
				Indexes: map[string]*IndexSchema{
					"id": {Name: "id", Unique: true, Indexer: &StringFieldIndex{Field: "ID"}},
				},
			},
			"extra": {
				Name: "extra",
				Indexes: map[string]*IndexSchema{
					"id": {Name: "id", Unique: true, Indexer: &StringFieldIndex{Field: "ID"}},
				},
			},
		},
	}
	other, err := NewMemDB(otherSchema)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if _, err := SnapshotDiff(context.Background(), snap, other.Snapshot()); !errors.Is(err, ErrSnapshotSchemaMismatch) {
		t.Fatalf("expected ErrSnapshotSchemaMismatch, got %v", err)
	}
}

// TestSnapshotDiff_EmptyTables verifies tables without rows are skipped
// cleanly while later tables still produce diffs.
func TestSnapshotDiff_EmptyTables(t *testing.T) {
	before, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	// "main" stays empty on both sides; "other" gets an insert.
	txn := before.Txn(true)
	mustInsert(t, txn, "other", &TestObject{ID: "x"})
	txn.Commit()

	iter, err := SnapshotDiff(context.Background(), newEmptyDiffDB(t), before.Snapshot())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	got := collectDiffs(t, iter)
	if len(got) != 1 || got[0].Table != "other" || got[0].Type != DiffInsert {
		t.Fatalf("expected one insert in other, got %#v", got)
	}
}

// newEmptyDiffDB returns an empty database with the diff test schema.
func newEmptyDiffDB(t *testing.T) *MemDB {
	t.Helper()
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	return db
}

// TestSnapshotDiff_ValueObjects exercises the comparable-value fallback in
// object equality (objects stored by value rather than pointer).
func TestSnapshotDiff_ValueObjects(t *testing.T) {
	schema := &DBSchema{
		Tables: map[string]*TableSchema{
			"main": {
				Name: "main",
				Indexes: map[string]*IndexSchema{
					"id": {Name: "id", Unique: true, Indexer: &StringFieldIndex{Field: "ID"}},
				},
			},
		},
	}
	db, err := NewMemDB(schema)
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	txn := db.Txn(true)
	mustInsert(t, txn, "main", &TestObject{ID: "same", Foo: "v"})
	mustInsert(t, txn, "main", &TestObject{ID: "changed", Foo: "v1"})
	txn.Commit()
	before := db.Snapshot()

	// Re-insert "same" with a fresh but deeply equal object to exercise the
	// value-equality fallback, and change "changed" so it must be reported.
	txn = db.Txn(true)
	mustInsert(t, txn, "main", &TestObject{ID: "same", Foo: "v"})
	mustInsert(t, txn, "main", &TestObject{ID: "changed", Foo: "v2"})
	txn.Commit()

	iter, err := SnapshotDiff(context.Background(), before, db.Snapshot())
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	got := collectDiffs(t, iter)
	if len(got) != 1 || got[0].Type != DiffUpdate || got[0].PrimaryKey[0] != 'c' {
		t.Fatalf("expected one update for changed, got %#v", got)
	}
}

// buildDiffBenchmarkDBs constructs two snapshots of one evolving database with
// nRows rows and roughly changeRate changed rows split across updates,
// inserts and deletes. Unchanged rows share object identity across the
// snapshots, matching how MemDB.Snapshot actually behaves. Fixed-width
// zero-padded IDs keep primary-key order aligned with numeric order.
func buildDiffBenchmarkDBs(t fataler, nRows int, changeRate float64) (before, after *MemDB, wantDiffs int) {
	t.Helper()
	db, err := NewMemDB(diffTestSchema())
	if err != nil {
		t.Fatalf("err: %v", err)
	}

	width := len(fmt.Sprintf("%d", nRows-1))
	id := func(i int) string { return fmt.Sprintf("%0*d", width, i) }

	changes := int(float64(nRows) * changeRate)
	updates := changes / 3
	inserts := changes / 3
	deletes := changes - updates - inserts

	// Populate the initial table.
	txn := db.Txn(true)
	for i := 0; i < nRows; i++ {
		mustInsert(t, txn, "main", &TestObject{ID: id(i), Foo: "v", Qux: []string{"q"}})
	}
	txn.Commit()

	before = db.Snapshot()

	// Apply updates, deletes and inserts in a second write transaction.
	txn = db.Txn(true)
	for i := 0; i < updates; i++ {
		mustInsert(t, txn, "main", &TestObject{ID: id(i), Foo: "changed", Qux: []string{"q2"}})
	}
	for i := 0; i < deletes; i++ {
		if err := txn.Delete("main", &TestObject{ID: id(nRows - 1 - i)}); err != nil {
			t.Fatalf("delete: %v", err)
		}
	}
	for i := 0; i < inserts; i++ {
		mustInsert(t, txn, "main", &TestObject{ID: id(nRows + i), Foo: "new"})
	}
	txn.Commit()

	after = db.Snapshot()
	return before, after, changes
}

func BenchmarkSnapshotDiff(b *testing.B) {
	const nRows = 1_000_000
	before, after, wantDiffs := buildDiffBenchmarkDBs(b, nRows, 0.001)
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		iter, err := SnapshotDiff(context.Background(), before, after)
		if err != nil {
			b.Fatalf("err: %v", err)
		}
		n := 0
		for d := iter.Next(); d != nil; d = iter.Next() {
			n++
		}
		if err := iter.Close(); err != nil {
			b.Fatalf("close: %v", err)
		}
		if n != wantDiffs {
			b.Fatalf("got %d diffs, want %d", n, wantDiffs)
		}
	}
}

// TestSnapshotDiff_BoundedAllocations verifies that when nothing changes, the
// number of allocations does not grow with the number of rows: the merge must
// not allocate per scanned row.
func TestSnapshotDiff_BoundedAllocations(t *testing.T) {
	sizes := []int{1_000, 10_000, 100_000}
	var first float64
	for i, n := range sizes {
		db, err := NewMemDB(diffTestSchema())
		if err != nil {
			t.Fatalf("err: %v", err)
		}
		txn := db.Txn(true)
		for j := 0; j < n; j++ {
			mustInsert(t, txn, "main", &TestObject{
				ID:  fmt.Sprintf("%06d", j),
				Foo: "v",
				Qux: []string{"q"},
			})
		}
		txn.Commit()
		before, after := db.Snapshot(), db.Snapshot()

		allocs := testing.AllocsPerRun(3, func() {
			iter, err := SnapshotDiff(context.Background(), before, after)
			if err != nil {
				t.Fatalf("err: %v", err)
			}
			if d := iter.Next(); d != nil {
				t.Fatalf("identical snapshots produced a diff: %#v", d)
			}
			if err := iter.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
		})
		t.Logf("rows=%d allocs_per_run=%.0f", n, allocs)
		if i == 0 {
			first = allocs
		} else if allocs > first*1.25 {
			t.Fatalf("allocations grew with row count: %d rows -> %.0f allocs, baseline %.0f",
				n, allocs, first)
		}
	}
}

// TestSnapshotDiff_ResourceBounds is the acceptance guard for one million rows
// at a 0.1% change rate: under two seconds wall clock and no more than 32 MiB
// of peak additional heap while iterating.
func TestSnapshotDiff_ResourceBounds(t *testing.T) {
	if testing.Short() {
		t.Skip("resource bound test skipped in -short mode")
	}
	const (
		nRows       = 1_000_000
		maxExtraMem = 32 << 20
		maxDuration = 2 * time.Second
	)

	before, after, wantDiffs := buildDiffBenchmarkDBs(t, nRows, 0.001)

	var ms1, ms2 runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&ms1)

	// Disable GC during the measured region so transient merge allocations
	// are retained and the peak is measured, not recycled.
	oldPercent := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(oldPercent)

	start := time.Now()
	iter, err := SnapshotDiff(context.Background(), before, after)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	// Drain without retaining the diffs so the measurement reflects only the
	// iterator's working set, not the caller's accumulation of the result.
	n := 0
	for d := iter.Next(); d != nil; d = iter.Next() {
		n++
	}
	elapsed := time.Since(start)
	if err := iter.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	runtime.ReadMemStats(&ms2)
	extra := int64(ms2.HeapInuse) - int64(ms1.HeapInuse)

	if n != wantDiffs {
		t.Fatalf("got %d diffs, want %d", n, wantDiffs)
	}
	if elapsed > maxDuration {
		t.Errorf("diff took %s, want <= %s", elapsed, maxDuration)
	}
	if extra > maxExtraMem {
		t.Errorf("peak additional heap %d MiB exceeds %d MiB", extra>>20, maxExtraMem>>20)
	}
	t.Logf("rows=%d diffs=%d elapsed=%s extra_heap=%d KiB",
		nRows, n, elapsed, extra>>10)
}
