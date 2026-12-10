# go-memdb

Provides the `memdb` package that implements a simple in-memory database
built on immutable radix trees. The database provides Atomicity, Consistency
and Isolation from ACID. Being that it is in-memory, it does not provide durability.
The database is instantiated with a schema that specifies the tables and indices
that exist and allows transactions to be executed.

The database provides the following:

* Multi-Version Concurrency Control (MVCC) - By leveraging immutable radix trees
  the database is able to support any number of concurrent readers without locking,
  and allows a writer to make progress.

* Transaction Support - The database allows for rich transactions, in which multiple
  objects are inserted, updated or deleted. The transactions can span multiple tables,
  and are applied atomically. The database provides atomicity and isolation in ACID
  terminology, such that until commit the updates are not visible.

* Rich Indexing - Tables can support any number of indexes, which can be simple like
  a single field index, or more advanced compound field indexes. Certain types like
  UUID can be efficiently compressed from strings into byte indexes for reduced
  storage requirements.

* Watches - Callers can populate a watch set as part of a query, which can be used to
  detect when a modification has been made to the database which affects the query
  results. This lets callers easily watch for changes in the database in a very general
  way.

* Coalesced Subscriptions - In addition to the one-shot query watch channels, MemDB
  provides long-lived `SubscribeTable`, `SubscribeTables` and `SubscribePrefix` entry
  points. Subscriptions can merge bursts of commits inside a configurable time window
  (`WithCoalesceWindow`), so a table updated thousands of times per second wakes each
  subscriber at a bounded rate instead of once per commit. Every notification carries
  the latest commit `Revision`, so the newest state is never lost even when intermediate
  commits are collapsed. Only commits that actually touch the subscribed table or index
  prefix notify; aborted transactions, empty write transactions and unrelated tables do
  not.

For the underlying immutable radix trees, see [go-immutable-radix](https://github.com/hashicorp/go-immutable-radix).

Documentation
=============

The full documentation is available on [Godoc](https://pkg.go.dev/github.com/hashicorp/go-memdb).

Example
=======

Below is a [simple example](https://play.golang.org/p/gCGE9FA4og1) of usage

```go
// Create a sample struct
type Person struct {
	Email string
	Name  string
	Age   int
}

// Create the DB schema
schema := &memdb.DBSchema{
	Tables: map[string]*memdb.TableSchema{
		"person": &memdb.TableSchema{
			Name: "person",
			Indexes: map[string]*memdb.IndexSchema{
				"id": &memdb.IndexSchema{
					Name:    "id",
					Unique:  true,
					Indexer: &memdb.StringFieldIndex{Field: "Email"},
				},
				"age": &memdb.IndexSchema{
					Name:    "age",
					Unique:  false,
					Indexer: &memdb.IntFieldIndex{Field: "Age"},
				},
			},
		},
	},
}

// Create a new data base
db, err := memdb.NewMemDB(schema)
if err != nil {
	panic(err)
}

// Create a write transaction
txn := db.Txn(true)

// Insert some people
people := []*Person{
	&Person{"joe@aol.com", "Joe", 30},
	&Person{"lucy@aol.com", "Lucy", 35},
	&Person{"tariq@aol.com", "Tariq", 21},
	&Person{"dorothy@aol.com", "Dorothy", 53},
}
for _, p := range people {
	if err := txn.Insert("person", p); err != nil {
		panic(err)
	}
}

// Commit the transaction
txn.Commit()

// Create read-only transaction
txn = db.Txn(false)
defer txn.Abort()

// Lookup by email
raw, err := txn.First("person", "id", "joe@aol.com")
if err != nil {
	panic(err)
}

// Say hi!
fmt.Printf("Hello %s!\n", raw.(*Person).Name)

// List all the people
it, err := txn.Get("person", "id")
if err != nil {
	panic(err)
}

fmt.Println("All the people:")
for obj := it.Next(); obj != nil; obj = it.Next() {
	p := obj.(*Person)
	fmt.Printf("  %s\n", p.Name)
}

// Range scan over people with ages between 25 and 35 inclusive
it, err = txn.LowerBound("person", "age", 25)
if err != nil {
	panic(err)
}

fmt.Println("People aged 25 - 35:")
for obj := it.Next(); obj != nil; obj = it.Next() {
	p := obj.(*Person)
	if p.Age > 35 {
		break
	}
	fmt.Printf("  %s is aged %d\n", p.Name, p.Age)
}
// Output:
// Hello Joe!
// All the people:
//   Dorothy
//   Joe
//   Lucy
//   Tariq
// People aged 25 - 35:
//   Joe is aged 30
//   Lucy is aged 35
```

Coalesced Subscriptions
=======================

The legacy `FirstWatch`/`Get` watch channels are one-shot: a high-frequency
table closes a fresh channel on every commit, which forces callers to rebuild
their query (and re-arm the watch) after each wake-up. For long-lived feeds,
use the `Subscribe*` entry points instead. A subscription stays active across
commits and, when given `WithCoalesceWindow`, merges all matching commits in
each window into a single `Notification` carrying the newest commit revision:

```go
// Subscribe to the whole "person" table, merging bursts into at most one
// notification per 10ms.
sub, err := db.SubscribeTable("person", memdb.WithCoalesceWindow(10*time.Millisecond))
if err != nil {
    panic(err)
}
defer sub.Close()

for n := range sub.Updates() {
    // n.Revision is the newest commit revision merged into this
    // notification. Rebuild the query in a fresh read transaction; the
    // root pointer was swapped before the notification was produced, so
    // the new state is already visible.
    txn := db.Txn(false)
    people, err := txn.Get("person", "age")
    txn.Abort()
    if err != nil {
        panic(err)
    }
    for obj := people.Next(); obj != nil; obj = people.Next() {
        _ = obj.(*Person)
    }
    _ = n.Revision
}
```

Scopes:

* `db.SubscribeTable("person", opts...)` — every commit that writes the table.
  `db.Subscribe(...)` is a shorthand.
* `db.SubscribeTables([]string{"person", "orders"}, opts...)` — a multi-table
  scope; `Notification.Table` reports the table of the newest matching commit.
* `db.SubscribePrefix("person", "name_prefix", "Armon", opts...)` — subscribes
  to index keys sharing the raw `Armon` prefix in the `name` index. The index
  name may include or omit the `_prefix` suffix, and the prefix uses the same
  raw-key convention as `Txn.Get("person", "name_prefix", "Armon")` (for
  `StringFieldIndex`, pass the field prefix without its trailing NUL
  terminator).

Options:

* `WithCoalesceWindow(d)` — at most one notification per subscriber per `d`;
  each notification reports the latest revision in the window. With the
  default zero window, matching commits are forwarded without time coalescing.
* `WithSubscribeBuffer(n)` — capacity of the `Updates` channel (default 1).
* `WithSubscribeContext(ctx)` — cancel the subscription (and release its
  goroutine) when `ctx` is cancelled. `Subscription.Close` does the same and is
  safe to call multiple times.

Notifications are only produced for commits that actually affect the scope:
aborted transactions and empty write transactions never notify, and a prefix
subscription is matched against the exact raw index keys (and prefix-subtree
deletions) of the commit. The legacy Watch API is unchanged.
