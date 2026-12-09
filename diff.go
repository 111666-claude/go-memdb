// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package memdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sort"

	iradix "github.com/hashicorp/go-immutable-radix"
)

var (
	// ErrNilDiffContext is returned by SnapshotDiff when the provided context
	// is nil.
	ErrNilDiffContext = errors.New("memdb: diff context is nil")

	// ErrNilSnapshot is returned by SnapshotDiff when either snapshot is nil.
	ErrNilSnapshot = errors.New("memdb: both before and after snapshots are required")

	// ErrSnapshotSchemaMismatch is returned by SnapshotDiff when the two
	// snapshots do not define the same set of tables.
	ErrSnapshotSchemaMismatch = errors.New("memdb: snapshots must use schemas with the same tables")
)

// invalidTableError is returned when a snapshot is missing a table's primary
// index, which indicates a corrupted or incompatible snapshot.
type invalidTableError struct {
	table string
}

func (e *invalidTableError) Error() string {
	return fmt.Sprintf("memdb: primary index for table %q not found in snapshot", e.table)
}

// DiffType describes the kind of change reported by a SnapshotDiffIterator.
type DiffType uint8

const (
	// DiffInsert means the primary key only exists in the "after" snapshot.
	DiffInsert DiffType = iota + 1

	// DiffUpdate means the primary key exists in both snapshots but the
	// stored objects differ.
	DiffUpdate

	// DiffDelete means the primary key only exists in the "before" snapshot.
	DiffDelete
)

// String returns a human readable name for the DiffType.
func (d DiffType) String() string {
	switch d {
	case DiffInsert:
		return "insert"
	case DiffUpdate:
		return "update"
	case DiffDelete:
		return "delete"
	default:
		return "unknown"
	}
}

// Diff describes the difference for a single primary key between two
// snapshots of the same table.
//
// Exactly one of the diff types is reported per primary key:
//
//   - DiffInsert: Before is nil and After holds the object from the "after"
//     snapshot.
//   - DiffUpdate: Before holds the object from the "before" snapshot and After
//     holds the object from the "after" snapshot.
//   - DiffDelete: Before holds the object from the "before" snapshot and After
//     is nil.
//
// Objects are returned by reference directly from their respective snapshot
// and must not be modified. PrimaryKey is the raw key of the table's primary
// index; it is backed by immutable snapshot memory and must also not be
// modified.
type Diff struct {
	// Table is the name of the table the change belongs to.
	Table string

	// Type is the kind of change.
	Type DiffType

	// PrimaryKey is the raw primary-index key of the changed object,
	// including any terminator bytes added by the indexer.
	PrimaryKey []byte

	// Before is the object as it appears in the "before" snapshot. It is nil
	// for DiffInsert.
	Before interface{}

	// After is the object as it appears in the "after" snapshot. It is nil
	// for DiffDelete.
	After interface{}
}

// SnapshotDiffIterator iterates over the differences between two MemDB
// snapshots.
//
// The iterator performs a streaming merge of the primary indexes and keeps
// only a constant amount of buffered state regardless of table size, so its
// peak memory does not grow with the number of rows.
//
// Next returns nil when every table has been consumed or when the context
// passed to SnapshotDiff has been cancelled; in the latter case Close (or the
// error returned by Next in subsequent calls) reports the context error.
type SnapshotDiffIterator interface {
	// Next returns the next primary-key difference, or nil when there are no
	// more.
	Next() *Diff

	// Close releases the iterator and returns the cancellation error if the
	// context was cancelled before iteration completed, otherwise nil. Calling
	// Close more than once is a no-op.
	Close() error
}

// SnapshotDiff creates a bounded-memory iterator over the differences between
// two MemDB snapshots. Both snapshots must use schemas defining the same set
// of tables. Neither snapshot is modified, and neither needs to remain the
// "live" database: snapshots produced with MemDB.Snapshot are sufficient.
//
// Diffs are produced by a single ordered merge of each table's primary index,
// so every primary key is visited at most once regardless of how many
// secondary indexes the table defines. Tables are visited in lexicographic
// order and diffs within a table are ordered by primary key, giving a
// deterministic order independent of the transaction that produced the
// snapshots.
//
// Cancellation through ctx stops iteration; callers must still call Close to
// release the iterator.
func SnapshotDiff(ctx context.Context, before, after *MemDB) (SnapshotDiffIterator, error) {
	if ctx == nil {
		return nil, ErrNilDiffContext
	}
	if before == nil || after == nil {
		return nil, ErrNilSnapshot
	}
	if len(before.schema.Tables) != len(after.schema.Tables) {
		return nil, ErrSnapshotSchemaMismatch
	}

	tables := make([]string, 0, len(before.schema.Tables))
	for name := range before.schema.Tables {
		if _, ok := after.schema.Tables[name]; !ok {
			return nil, ErrSnapshotSchemaMismatch
		}
		tables = append(tables, name)
	}
	sort.Strings(tables)

	d := &snapshotDiffIterator{
		ctx:    ctx,
		before: before,
		after:  after,
		tables: tables,
	}
	if err := d.nextTable(); err != nil {
		return nil, err
	}
	return d, nil
}

// diffEntry is one buffered position of the streaming primary-index merge.
// It is held by value so advancing the merge allocates no per-row memory.
type diffEntry struct {
	key []byte
	obj interface{}
}

// snapshotDiffIterator merges the primary indexes of two snapshots one table
// at a time. Apart from the two current merge entries it holds no per-row
// state, so memory use stays constant as the number of rows grows.
type snapshotDiffIterator struct {
	ctx             context.Context
	before, after   *MemDB
	tables          []string
	tableIdx        int
	table           string
	beforeIter      *iradix.Iterator
	afterIter       *iradix.Iterator
	beforeCur       diffEntry
	afterCur        diffEntry
	beforeExhausted bool
	afterExhausted  bool
	closed          bool
	err             error
}

// Next returns the next difference across the remaining tables.
func (d *snapshotDiffIterator) Next() *Diff {
	if d.closed {
		return nil
	}
	if err := d.ctx.Err(); err != nil {
		d.err = err
		return nil
	}

	for {
		// Advance to the next table when the current one is fully merged.
		// Continue immediately so an empty next table is skipped instead of
		// falling through to the switch with zero-value merge entries.
		if d.beforeExhausted && d.afterExhausted {
			if err := d.nextTable(); err != nil {
				d.err = err
				return nil
			}
			if d.closed {
				// All tables have been consumed (or the table transition
				// recorded a pending cancellation error).
				return nil
			}
			continue
		}

		switch {
		case d.beforeExhausted:
			// Only the after snapshot still has rows: inserts.
			entry := d.afterCur
			d.advanceAfter()
			return d.diff(DiffInsert, nil, entry.obj, entry.key)

		case d.afterExhausted:
			// Only the before snapshot still has rows: deletes.
			entry := d.beforeCur
			d.advanceBefore()
			return d.diff(DiffDelete, entry.obj, nil, entry.key)
		}

		switch bytes.Compare(d.beforeCur.key, d.afterCur.key) {
		case 0:
			// Same primary key in both snapshots: an update if the objects
			// differ, otherwise skip it entirely.
			beforeEntry, afterEntry := d.beforeCur, d.afterCur
			d.advanceBefore()
			d.advanceAfter()
			if objectsEqual(beforeEntry.obj, afterEntry.obj) {
				continue
			}
			return d.diff(DiffUpdate, beforeEntry.obj, afterEntry.obj, afterEntry.key)

		case -1:
			// The before key has no counterpart in after: a delete.
			entry := d.beforeCur
			d.advanceBefore()
			return d.diff(DiffDelete, entry.obj, nil, entry.key)

		default:
			// The after key has no counterpart in before: an insert.
			entry := d.afterCur
			d.advanceAfter()
			return d.diff(DiffInsert, nil, entry.obj, entry.key)
		}
	}
}

// Close marks the iterator as finished and retains any pending error.
func (d *snapshotDiffIterator) Close() error {
	d.closed = true
	if d.err == nil {
		d.err = d.ctx.Err()
	}
	return d.err
}

// nextTable positions the merge on the next table, or marks the iterator
// closed once every table has been consumed.
func (d *snapshotDiffIterator) nextTable() error {
	if d.tableIdx >= len(d.tables) {
		d.closed = true
		return nil
	}
	if err := d.ctx.Err(); err != nil {
		d.err = err
		d.closed = true
		return err
	}

	d.table = d.tables[d.tableIdx]
	d.tableIdx++

	beforeTree, err := d.primaryTree(d.before, d.table)
	if err != nil {
		d.closed = true
		return err
	}
	afterTree, err := d.primaryTree(d.after, d.table)
	if err != nil {
		d.closed = true
		return err
	}

	d.beforeIter = beforeTree.Root().Iterator()
	d.beforeIter.SeekPrefix(nil)
	d.afterIter = afterTree.Root().Iterator()
	d.afterIter.SeekPrefix(nil)
	d.beforeExhausted = false
	d.afterExhausted = false
	d.beforeCur = diffEntry{}
	d.afterCur = diffEntry{}
	d.advanceBefore()
	d.advanceAfter()
	return nil
}

// primaryTree returns the primary-index tree of a table from a snapshot.
func (d *snapshotDiffIterator) primaryTree(snap *MemDB, table string) (*iradix.Tree, error) {
	raw, ok := snap.getRoot().Get(indexPath(table, id))
	if !ok {
		return nil, &invalidTableError{table: table}
	}
	return raw.(*iradix.Tree), nil
}

// advanceBefore loads the next before-snapshot entry.
func (d *snapshotDiffIterator) advanceBefore() {
	if d.beforeExhausted {
		return
	}
	key, obj, ok := d.beforeIter.Next()
	// A nil key marks the end of the tree even if the iterator reports ok;
	// every real primary-index key carries at least one terminator byte.
	if !ok || key == nil {
		d.beforeExhausted = true
		d.beforeCur = diffEntry{}
		return
	}
	d.beforeCur = diffEntry{key: key, obj: obj}
}

// advanceAfter loads the next after-snapshot entry.
func (d *snapshotDiffIterator) advanceAfter() {
	if d.afterExhausted {
		return
	}
	key, obj, ok := d.afterIter.Next()
	// A nil key marks the end of the tree even if the iterator reports ok;
	// every real primary-index key carries at least one terminator byte.
	if !ok || key == nil {
		d.afterExhausted = true
		d.afterCur = diffEntry{}
		return
	}
	d.afterCur = diffEntry{key: key, obj: obj}
}

// diff builds a Diff value for the current table.
func (d *snapshotDiffIterator) diff(typ DiffType, before, after interface{}, key []byte) *Diff {
	return &Diff{
		Table:      d.table,
		Type:       typ,
		PrimaryKey: key,
		Before:     before,
		After:      after,
	}
}

// objectsEqual reports whether two stored objects represent the same value.
// Pointer identity is the common fast path because unchanged rows keep the
// same object reference across snapshots. reflect.Value.Equal on a pointer
// type only compares addresses, so non-identical values (including pointers)
// fall through to a deep comparison.
func objectsEqual(a, b interface{}) bool {
	if a == b {
		return true
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if va.IsValid() && vb.IsValid() && va.Type() == vb.Type() &&
		va.Kind() != reflect.Ptr && va.Type().Comparable() {
		return va.Equal(vb)
	}
	return reflect.DeepEqual(a, b)
}
