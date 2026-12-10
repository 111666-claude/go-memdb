## Unreleased

### Improvements

* Add `MemDB.SubscribeTable`, `MemDB.SubscribeTables` and
  `MemDB.SubscribePrefix`, long-lived subscription entry points with optional
  time-window coalescing (`WithCoalesceWindow`). Subscribers receive
  `Notification` values carrying the newest commit `Revision` merged into each
  window, so high-frequency tables no longer wake every subscriber once per
  commit and the final revision is never collapsed away. Only commits that
  actually touch the subscribed table or index prefix notify; aborted
  transactions, empty write transactions and unrelated tables do not.
  Cancellation via `Subscription.Close` or `WithSubscribeContext` releases the
  subscription's goroutine, and the existing one-shot Watch API is unchanged.
  `MemDB.Revision` exposes the monotonic commit counter used as the
  notification watermark.

### Changes

### Fixed

### Security
