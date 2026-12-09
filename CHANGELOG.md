## Unreleased

### Improvements

* Add `SnapshotDiff`, a bounded-memory iterator that streams the insert,
  update and delete differences between two MemDB snapshots. It performs a
  single ordered merge of each table's primary index, so every primary key is
  reported at most once regardless of the number of secondary indexes and
  memory use stays constant as the number of rows grows. Cancellation is
  supported via `context.Context`.

### Changes

### Fixed

### Security
