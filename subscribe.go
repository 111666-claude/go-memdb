// Copyright IBM Corp. 2015, 2026
// SPDX-License-Identifier: MPL-2.0

package memdb

import (
	"bytes"
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Notification is a coalesced change notification delivered to a
// Subscription.
//
// A notification never describes a single mutation: all commits that matched
// the subscription scope during one coalescing window are merged, and the
// notification reports the newest revision among them. Intermediate
// revisions are intentionally collapsed; consumers that rebuild their query
// after receiving a notification always observe the state at or after
// Revision.
type Notification struct {
	// Revision is the monotonic commit revision (see MemDB.Revision) of the
	// newest committed transaction that matched the subscription scope and
	// was merged into this notification.
	Revision uint64

	// Table is the table affected by the newest matching commit merged into
	// this notification. It is always the subscribed table for table and
	// prefix scopes; for a scope spanning several tables it identifies the
	// table of the latest matching commit.
	Table string
}

// SubscribeOption configures a Subscription created by
// MemDB.SubscribeTable, MemDB.SubscribeTables or MemDB.SubscribePrefix.
type SubscribeOption func(*subscribeConfig)

// subscribeConfig holds the resolved subscription options.
type subscribeConfig struct {
	// coalesceWindow is the time window over which matching commits are
	// merged into a single Notification. A value of zero disables
	// time-based coalescing and forwards matching commits as they arrive.
	coalesceWindow time.Duration

	// buffer is the capacity of the Notification channel returned by
	// Subscription.Updates.
	buffer int

	// ctx optionally bounds the lifetime of the subscription.
	ctx context.Context
}

// WithCoalesceWindow enables time-window coalescing. For a positive window d,
// a subscription delivers at most one Notification per d interval even when
// many matching commits occur, and every delivered notification carries the
// newest revision observed during the window. This bounds the rate at which
// high-frequency tables wake up subscribers and lets callers rebuild their
// queries at a controlled rate instead of once per commit.
//
// The zero value (the default) disables coalescing: each matching commit is
// forwarded as soon as the subscription pump can deliver it.
func WithCoalesceWindow(d time.Duration) SubscribeOption {
	return func(c *subscribeConfig) {
		c.coalesceWindow = d
	}
}

// WithSubscribeBuffer sets the capacity of the channel returned by
// Subscription.Updates. The default capacity is 1. A larger buffer lets the
// subscription pump keep coalescing while a slow consumer catches up; the
// newest revision is always reported by the next notification.
func WithSubscribeBuffer(n int) SubscribeOption {
	return func(c *subscribeConfig) {
		if n >= 0 {
			c.buffer = n
		}
	}
}

// WithSubscribeContext binds the lifetime of the subscription to ctx. When
// ctx is cancelled the subscription is closed, its Updates channel is closed
// and every goroutine owned by the subscription exits. This is equivalent to
// calling Subscription.Close when ctx is done.
func WithSubscribeContext(ctx context.Context) SubscribeOption {
	return func(c *subscribeConfig) {
		if ctx != nil {
			c.ctx = ctx
		}
	}
}

// scopeKind identifies the kind of a Subscription scope.
type scopeKind uint8

const (
	// scopeTable subscribes to one whole table.
	scopeTable scopeKind = iota
	// scopeTables subscribes to several whole tables.
	scopeTables
	// scopePrefix subscribes to raw index keys sharing a prefix.
	scopePrefix
)

// subScope describes the set of commits a Subscription is interested in.
type subScope struct {
	kind scopeKind

	// tables is the set of whole tables covered by scopeTable and
	// scopeTables. It is empty for scopePrefix, which is registered directly
	// in the prefix index instead.
	tables map[string]struct{}

	// The following fields are used by scopePrefix.
	table  string
	index  string
	prefix []byte
}

// Subscription is a long-lived change feed for a fixed scope: one table,
// several tables, or an index prefix. Unlike the one-shot watch channels
// returned by Txn.FirstWatch and Txn.Get, a Subscription stays active across
// commits and optionally coalesces bursts of matching commits into a bounded
// number of Notifications.
//
// A Subscription is safe for concurrent use by one consumer goroutine reading
// Updates and any number of goroutines calling Close. The zero value is not
// usable; create one through a MemDB Subscribe method.
type Subscription struct {
	db    *MemDB
	scope subScope
	cfg   subscribeConfig

	ctx    context.Context
	cancel context.CancelFunc

	// out is the channel delivered to the caller. It is closed exactly once
	// when the pump goroutine exits.
	out chan Notification

	// wake is a one-slot edge signal used only in uncoalesced mode
	// (coalesceWindow == 0). Sends are non-blocking because pending state is
	// carried by the revision cell and the pump always re-reads it.
	wake chan struct{}

	// pumpDone is closed when the pump goroutine has exited and all of its
	// cleanup (registry removal and closing out) has completed.
	pumpDone chan struct{}

	// rev is the pending revision cell read by the pump. Single-table
	// scopes share the registry's per-table watermark (rev points at the
	// registry cell); multi-table and prefix scopes own their cell.
	rev    *atomic.Uint64
	ownRev atomic.Uint64

	// pendingTableID is the registry ID of the table of the newest matching
	// commit. Only used for scopeTables.
	pendingTableID atomic.Uint32

	// lastSentRev is the revision of the last notification successfully sent
	// to out. Only the pump goroutine accesses it.
	lastSentRev uint64
}

// Updates returns the channel over which coalesced Notifications are
// delivered. The channel is closed when the subscription is closed with
// Close or when the context passed through WithSubscribeContext is cancelled.
func (s *Subscription) Updates() <-chan Notification {
	return s.out
}

// Done returns a channel that is closed when the subscription has ended,
// either because Close was called or because its bound context was cancelled.
func (s *Subscription) Done() <-chan struct{} {
	return s.ctx.Done()
}

// Close ends the subscription, unregisters its scope from the MemDB and waits
// until the subscription's pump goroutine has exited. It is safe to call
// multiple times and concurrently with reading Updates; after Close the
// Updates channel is closed and no further Notifications are sent.
func (s *Subscription) Close() error {
	s.cancel()
	<-s.pumpDone
	return nil
}

// kick wakes an uncoalesced pump after a matching commit. Coalesced pumps
// poll their revision cell on their own window ticker and need no signal.
func (s *Subscription) kick() {
	if s.cfg.coalesceWindow == 0 {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

// markPending records that a commit matched a subscription whose revision
// cell is private (multi-table and prefix scopes). It is called from
// Txn.Commit on the single writer goroutine and must stay lock-free and
// allocation-free.
func (s *Subscription) markPending(rev uint64, tableID uint32) {
	s.rev.Store(rev)
	if s.scope.kind == scopeTables {
		s.pendingTableID.Store(tableID)
	}
	s.kick()
}

// tableNameForPending resolves the table name to report for the newest
// pending commit. Fixed scopes always report their own table; multi-table
// scopes resolve the atomic table ID assigned by the registry.
func (s *Subscription) tableNameForPending() string {
	switch s.scope.kind {
	case scopeTable:
		for t := range s.scope.tables {
			return t
		}
	case scopePrefix:
		return s.scope.table
	case scopeTables:
		id := s.pendingTableID.Load()
		if int(id) < len(s.db.subs.tableName) {
			return s.db.subs.tableName[id]
		}
	}
	return ""
}

// flushPending forwards the newest pending revision if it has not been sent
// yet. It is the only place that sends on out, so notifications are ordered
// and no revision is sent twice. A blocked consumer applies backpressure to
// the pump only; the commit path never blocks on a subscriber.
func (s *Subscription) flushPending() {
	rev := s.rev.Load()
	if rev == 0 || rev <= s.lastSentRev {
		return
	}

	n := Notification{
		Revision: rev,
		Table:    s.tableNameForPending(),
	}

	// Select on ctx.Done so Close (or context cancellation) unblocks a send
	// to a consumer that has stopped reading.
	select {
	case s.out <- n:
		s.lastSentRev = rev
	case <-s.ctx.Done():
	}
}

// run is the single goroutine owned by a Subscription. In coalesced mode it
// flushes the pending state once per window; in uncoalesced mode it flushes
// on every edge signal. Either way it exits promptly when the subscription
// context is done and performs all teardown exactly once.
func (s *Subscription) run() {
	// LIFO order: close the caller channel first, then leave the registry,
	// then signal Close waiters that the goroutine is fully gone.
	defer close(s.pumpDone)
	defer s.db.subs.remove(s)
	defer close(s.out)

	if window := s.cfg.coalesceWindow; window > 0 {
		ticker := time.NewTicker(window)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				s.flushPending()
			case <-s.ctx.Done():
				return
			}
		}
	}

	for {
		select {
		case <-s.wake:
			s.flushPending()
		case <-s.ctx.Done():
			return
		}
	}
}

// SubscribeTable creates a long-lived subscription to every committed change
// to the named table. Only transactions that actually wrote to the table mark
// the subscription; aborted transactions, empty write transactions and
// commits to other tables never produce a Notification.
//
// Pass WithCoalesceWindow to merge bursts of commits into at most one
// Notification per window.
func (db *MemDB) SubscribeTable(table string, opts ...SubscribeOption) (*Subscription, error) {
	if db.schema == nil {
		return nil, fmt.Errorf("memdb: database has no schema")
	}
	if _, ok := db.schema.Tables[table]; !ok {
		return nil, fmt.Errorf("memdb: unknown table %q", table)
	}
	return db.newSubscription(subScope{
		kind:   scopeTable,
		tables: map[string]struct{}{table: {}},
	}, opts)
}

// Subscribe creates a long-lived subscription to every committed change to
// the named table. It is a shorthand for SubscribeTable; see that method for
// the full semantics and available options (notably WithCoalesceWindow).
func (db *MemDB) Subscribe(table string, opts ...SubscribeOption) (*Subscription, error) {
	return db.SubscribeTable(table, opts...)
}

// SubscribeTables creates a long-lived subscription to committed changes in
// any of the named tables (a multi-table scope). A commit that writes any
// listed table marks the subscription; commits to tables outside the list do
// not. The Notification.Table field identifies the table of the newest
// matching commit.
//
// Pass WithCoalesceWindow to merge bursts across all listed tables.
func (db *MemDB) SubscribeTables(tables []string, opts ...SubscribeOption) (*Subscription, error) {
	if db.schema == nil {
		return nil, fmt.Errorf("memdb: database has no schema")
	}
	if len(tables) == 0 {
		return nil, fmt.Errorf("memdb: SubscribeTables requires at least one table")
	}

	scope := subScope{
		kind:   scopeTables,
		tables: make(map[string]struct{}, len(tables)),
	}
	for _, table := range tables {
		if _, ok := db.schema.Tables[table]; !ok {
			return nil, fmt.Errorf("memdb: unknown table %q", table)
		}
		scope.tables[table] = struct{}{}
	}
	return db.newSubscription(scope, opts)
}

// SubscribePrefix creates a long-lived subscription to changes whose raw index
// keys share the given byte prefix in table's index. This is the durable,
// coalescible counterpart of a prefix query such as
// txn.Get(table, index+"_prefix", prefix): index may be given with or without
// the "_prefix" suffix.
//
// prefix is the raw index-key prefix, i.e. the bytes produced by the index's
// PrefixIndexer.PrefixFromArgs (for StringFieldIndex that is the field value
// without the trailing NUL terminator). A commit triggers the subscription
// only when it inserts, updates or deletes an index key with that prefix, or
// deletes a subtree whose prefix overlaps it; writes to other prefixes or
// other indexes do not.
//
// Pass WithCoalesceWindow to merge bursts of matching commits.
func (db *MemDB) SubscribePrefix(table, index, prefix string, opts ...SubscribeOption) (*Subscription, error) {
	if db.schema == nil {
		return nil, fmt.Errorf("memdb: database has no schema")
	}
	tableSchema, ok := db.schema.Tables[table]
	if !ok {
		return nil, fmt.Errorf("memdb: unknown table %q", table)
	}

	// Accept the same "_prefix" index naming used by Txn.Get.
	indexName := strings.TrimSuffix(index, "_prefix")
	if _, ok := tableSchema.Indexes[indexName]; !ok {
		return nil, fmt.Errorf("memdb: unknown index %q on table %q", index, table)
	}

	return db.newSubscription(subScope{
		kind:   scopePrefix,
		table:  table,
		index:  indexName,
		prefix: []byte(prefix),
	}, opts)
}

// newSubscription resolves options, registers the scope and starts the
// pump goroutine.
func (db *MemDB) newSubscription(scope subScope, opts []SubscribeOption) (*Subscription, error) {
	cfg := subscribeConfig{buffer: 1}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.buffer < 0 {
		cfg.buffer = 1
	}

	parent := cfg.ctx
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithCancel(parent)

	s := &Subscription{
		db:       db,
		scope:    scope,
		cfg:      cfg,
		ctx:      ctx,
		cancel:   cancel,
		out:      make(chan Notification, cfg.buffer),
		wake:     make(chan struct{}, 1),
		pumpDone: make(chan struct{}),
	}

	// Single-table scopes read the registry's shared per-table revision
	// watermark, so a commit fans out once per table regardless of how many
	// subscribers the table has. Other scopes keep a private cell.
	if scope.kind == scopeTable {
		for table := range scope.tables {
			s.rev = db.subs.tableRev[table]
		}
	} else {
		s.rev = &s.ownRev
	}

	db.subs.add(s)
	go s.run()
	return s, nil
}

// registrySnapshot is an immutable published view of the subscription
// indexes. The commit path loads it atomically and never takes the registry
// lock; subscription changes publish a fresh snapshot under the registry
// mutex. Slices in a snapshot are never mutated after publication, so an
// in-flight commit keeps using a snapshot even while subscriptions close.
type registrySnapshot struct {
	// singleImmediate maps a table to its uncoalesced single-table
	// subscriptions. Coalesced single-table subscriptions need no entry:
	// their pumps poll the shared table revision cell.
	singleImmediate map[string][]*Subscription

	// multi maps a table to the multi-table subscriptions whose scope
	// covers it; their pending state is per-subscription.
	multi map[string][]*Subscription

	// prefix maps a (table, index) pair to its prefix subscriptions.
	prefix map[tableIndex][]*Subscription

	// prefixInterest is the set of (table, index) pairs with at least one
	// prefix subscription; the transaction write path uses it to decide
	// whether to record touched keys.
	prefixInterest map[tableIndex]struct{}
}

// subscriptionRegistry tracks all live subscriptions of one MemDB and fans
// committed transactions out to the scopes they affect.
type subscriptionRegistry struct {
	// active is the number of live subscriptions. The commit path uses it
	// as a lock-free fast path when no subscription exists.
	active atomic.Int64

	// mu guards the source-of-truth maps below and snapshot publication.
	mu sync.Mutex

	// singleAll holds every live single-table subscription by table.
	singleAll map[string]map[*Subscription]struct{}

	// multiAll holds every live multi-table subscription by covered table.
	multiAll map[string]map[*Subscription]struct{}

	// prefixAll holds every live prefix subscription by (table, index).
	prefixAll map[tableIndex][]*Subscription

	// snap is the immutable view used by the commit path.
	snap atomic.Pointer[registrySnapshot]

	// tableRev is the shared newest-commit revision watermark per schema
	// table. Cells are created once and never replaced.
	tableRev map[string]*atomic.Uint64

	// tableID assigns each schema table a stable dense ID used to report
	// Table names from allocation-free atomic state.
	tableID   map[string]uint32
	tableName []string
}

// newSubscriptionRegistry builds an empty registry for the given schema.
func newSubscriptionRegistry(schema *DBSchema) *subscriptionRegistry {
	r := &subscriptionRegistry{
		singleAll: make(map[string]map[*Subscription]struct{}),
		multiAll:  make(map[string]map[*Subscription]struct{}),
		prefixAll: make(map[tableIndex][]*Subscription),
		tableRev:  make(map[string]*atomic.Uint64),
		tableID:   make(map[string]uint32),
	}

	names := make([]string, 0, len(schema.Tables))
	for name := range schema.Tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for i, name := range names {
		r.tableID[name] = uint32(i)
		r.tableName = append(r.tableName, name)
		r.tableRev[name] = &atomic.Uint64{}
	}

	r.publishLocked()
	return r
}

// add registers a subscription's scope.
func (r *subscriptionRegistry) add(s *Subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()

	switch s.scope.kind {
	case scopeTable:
		for table := range s.scope.tables {
			set := r.singleAll[table]
			if set == nil {
				set = make(map[*Subscription]struct{})
				r.singleAll[table] = set
			}
			set[s] = struct{}{}
		}
	case scopeTables:
		for table := range s.scope.tables {
			set := r.multiAll[table]
			if set == nil {
				set = make(map[*Subscription]struct{})
				r.multiAll[table] = set
			}
			set[s] = struct{}{}
		}
	case scopePrefix:
		ti := tableIndex{Table: s.scope.table, Index: s.scope.index}
		r.prefixAll[ti] = append(r.prefixAll[ti], s)
	}

	r.active.Add(1)
	r.publishLocked()
}

// remove unregisters a subscription's scope. It is called from the
// subscription pump's teardown exactly once.
func (r *subscriptionRegistry) remove(s *Subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()

	switch s.scope.kind {
	case scopeTable:
		for table := range s.scope.tables {
			if set := r.singleAll[table]; set != nil {
				delete(set, s)
				if len(set) == 0 {
					delete(r.singleAll, table)
				}
			}
		}
	case scopeTables:
		for table := range s.scope.tables {
			if set := r.multiAll[table]; set != nil {
				delete(set, s)
				if len(set) == 0 {
					delete(r.multiAll, table)
				}
			}
		}
	case scopePrefix:
		ti := tableIndex{Table: s.scope.table, Index: s.scope.index}
		subs := r.prefixAll[ti]
		for i, candidate := range subs {
			if candidate == s {
				r.prefixAll[ti] = append(subs[:i], subs[i+1:]...)
				break
			}
		}
		if len(r.prefixAll[ti]) == 0 {
			delete(r.prefixAll, ti)
		}
	}

	r.active.Add(-1)
	r.publishLocked()
}

// publishLocked builds and atomically publishes an immutable snapshot of the
// current indexes. Callers must hold r.mu.
func (r *subscriptionRegistry) publishLocked() {
	snap := &registrySnapshot{
		singleImmediate: make(map[string][]*Subscription),
		multi:           make(map[string][]*Subscription),
		prefix:          make(map[tableIndex][]*Subscription),
		prefixInterest:  make(map[tableIndex]struct{}),
	}

	for table, set := range r.singleAll {
		var immediate []*Subscription
		for s := range set {
			if s.cfg.coalesceWindow == 0 {
				immediate = append(immediate, s)
			}
		}
		if len(immediate) > 0 {
			snap.singleImmediate[table] = immediate
		}
	}

	for table, set := range r.multiAll {
		subs := make([]*Subscription, 0, len(set))
		for s := range set {
			subs = append(subs, s)
		}
		snap.multi[table] = subs
	}

	for ti, subs := range r.prefixAll {
		snap.prefix[ti] = append([]*Subscription(nil), subs...)
		snap.prefixInterest[ti] = struct{}{}
	}

	r.snap.Store(snap)
}

// prefixInterested reports whether any prefix subscription exists for the
// given (table, index) pair. It is safe to call from the transaction write
// path without taking the registry lock.
func (r *subscriptionRegistry) prefixInterested(ti tableIndex) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	_, ok := snap.prefixInterest[ti]
	return ok
}

// notifyCommit fans a committed transaction out to every subscription whose
// scope is affected. It is invoked from Txn.Commit after the root pointer has
// been swapped and the legacy radix watch channels have been notified, so
// wake-up handlers can already read the new state.
//
// The revision is the new MemDB commit revision. Only scopes whose target
// range was actually touched are marked; the pumps coalesce the marks.
func (r *subscriptionRegistry) notifyCommit(txn *Txn, revision uint64) {
	if r == nil || r.active.Load() == 0 {
		return
	}
	snap := r.snap.Load()
	if snap == nil {
		return
	}

	// Whole-table scopes. txn.modified contains one entry per touched
	// (table, index) sub-transaction; every mutation path writes the table's
	// indexes through writableIndex, so any entry for a table proves the
	// transaction wrote that table. Empty transactions have a nil modified
	// map and therefore notify nothing.
	//
	// The shared per-table revision cell is updated once per touched index
	// entry; storing the same revision twice is harmless. Coalesced
	// single-table subscribers never appear in the snapshot slices and are
	// therefore O(1) per table on the commit path regardless of subscriber
	// count.
	for ti := range txn.modified {
		if cell := r.tableRev[ti.Table]; cell != nil {
			cell.Store(revision)
		}
		tableID := r.tableID[ti.Table]

		for _, s := range snap.multi[ti.Table] {
			s.markPending(revision, tableID)
		}
		for _, s := range snap.singleImmediate[ti.Table] {
			// The shared cell already holds the revision; only the edge
			// wake for uncoalesced pumps remains.
			s.kick()
		}
	}

	// Prefix scopes. The transaction recorded the exact raw index keys it
	// wrote (and any prefix subtree deletions) only when prefix
	// subscriptions existed, so matching is precise at the key level.
	for ti, subs := range snap.prefix {
		keys := txn.touched[ti]
		prefixDeletes := txn.prefixDeletes[ti]
		for _, s := range subs {
			if prefixScopeAffected(s.scope.prefix, keys, prefixDeletes) {
				s.markPending(revision, r.tableID[ti.Table])
			}
		}
	}
}

// prefixScopeAffected reports whether a prefix subscription with subPrefix is
// affected by the recorded written keys and prefix-subtree deletions of a
// commit.
func prefixScopeAffected(subPrefix []byte, keys [][]byte, prefixDeletes [][]byte) bool {
	for _, key := range keys {
		if bytes.HasPrefix(key, subPrefix) {
			return true
		}
	}
	for _, deleted := range prefixDeletes {
		// A subtree delete of `deleted` removes all keys with that prefix.
		// The two prefix ranges intersect when either prefix is a prefix of
		// the other.
		if bytes.HasPrefix(deleted, subPrefix) || bytes.HasPrefix(subPrefix, deleted) {
			return true
		}
	}
	return false
}

// recordTouchedKeys records raw index keys written by a transaction for
// prefix subscription matching. It is a no-op unless a prefix subscription
// exists on the (table, index) pair, keeping the hot path allocation-free
// for deployments that only use table scopes or the legacy Watch API.
func (txn *Txn) recordTouchedKeys(table, index string, keys [][]byte) {
	if len(keys) == 0 {
		return
	}
	registry := txn.db.subs
	ti := tableIndex{Table: table, Index: index}
	if !registry.prefixInterested(ti) {
		return
	}
	if txn.touched == nil {
		txn.touched = make(map[tableIndex][][]byte)
	}
	txn.touched[ti] = append(txn.touched[ti], keys...)
}

// recordPrefixDelete records a prefix-subtree deletion for prefix matching.
func (txn *Txn) recordPrefixDelete(table, index string, prefix []byte) {
	registry := txn.db.subs
	ti := tableIndex{Table: table, Index: index}
	if !registry.prefixInterested(ti) {
		return
	}
	if txn.prefixDeletes == nil {
		txn.prefixDeletes = make(map[tableIndex][][]byte)
	}
	txn.prefixDeletes[ti] = append(txn.prefixDeletes[ti], prefix)
}
