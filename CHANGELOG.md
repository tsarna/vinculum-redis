# Changelog

## [Unreleased]

## v0.9.1 (2026-11-28)

### Fixed

- **A failed settle of a stream entry is logged.** The settle points that
  settle on the framework's behalf discard what a settle returns, so an XACK
  that failed there, such as one against a connection a shutdown had already
  closed, left the entry pending with nothing in the log. Every failed settle
  is now logged at Warn with the consumer, stream, entry ID, verb and error,
  through vinculum-bus's `OnSettleFailure`. Requires vinculum-bus v0.21.0.

## v0.9.0 (2026-09-06)

### Added

- **`Drain`, so a consumer can stop reading without stopping.** Stopping used
  to be one action: cancel everything and close. That is the wrong shape for a
  graceful shutdown, where a process wants to stop *accepting* entries long
  before it stops being able to acknowledge them — because the acknowledgement
  travels over the same connection the stop closes.

  `Drain(ctx)` ends the `XREADGROUP` loop and waits for the batch in hand to
  finish delivering. Everything else is left alone: the client stays open,
  settlers already handed out stay valid, and an entry still travelling through
  a queue downstream acknowledges normally when it lands. `Stop` then closes up
  afterwards, with nothing left owed.

  The wait is bounded by the caller's context, because what it waits for is
  user-supplied work.

- **`Unsettled`, the count of deliveries nothing has settled yet.** Not the
  length of the pending entries list: an entry left pending by a nack is
  Redis's business, and nothing in this process is going to acknowledge it.
  This is the narrower number a shutdown can usefully wait for — acknowledgements
  that are still coming.

### Changed

- **`Stop` no longer waits without a bound after a drain that timed out.** The
  drain has already given that delivery a bounded chance to finish and it did
  not take it; waiting again, with no bound and nothing to interrupt it, would
  let one stuck action stop the process from exiting. `Stop` cancels and reports
  instead. Whether the delivery is *still* running is checked when `Stop` asks
  rather than remembered from the drain, since a whole shutdown phase separates
  the two and the answer usually changes in between.

- **`Start` refuses to restart a consumer whose previous delivery is still
  running**, rather than starting a second loop over the top of it and leaving
  the next `Stop` waiting on the abandoned half of a `WaitGroup`.

## v0.8.0 (2026-09-01)

### Changed

- **`auto_ack` acknowledges when the work finishes, not when delivery
  returns.** The two are the same thing only while delivery is synchronous. Put
  an async queue, a bus hop, or a state machine downstream and delivery returns
  the moment the entry is *enqueued* — so the entry was XACKed before anything
  had handled it, and a handler that then failed had nothing left to redeliver.

  The consumer now marks its settler as framework-settled and lets whatever
  finishes the work settle it, however many hops away that happens. This makes
  `queue_size` alongside automatic acknowledgement correct, where before it was
  a way to lose entries.

  A failed handler nacks, which on Redis Streams means leaving the entry in the
  pending entries list for `reclaim_min_idle` to hand to another consumer —
  what used to happen implicitly, now with a log line saying why.

  `WithAutoAck` keeps its name and its meaning as a configuration: "vinculum
  acknowledges for you". What changed is when.

## v0.7.0 (2026-08-30)

### Added

- **Every delivery carries a settler.** Acknowledgement is a property of the
  delivery, not of the payload and not of the subscriber that handles it, and
  `fields` cannot carry it — the bus rewrites those per subscription. So the
  consumer now puts a `bus.Settler` (vinculum-bus v0.18.0) on the context it
  delivers with, and anything downstream — past transforms, an async queue, and
  any number of bus hops — can settle the entry without knowing it came from
  Redis:

  ```go
  if s := bus.SettlerFromContext(ctx); s != nil {
      settled, err := s.Ack(ctx)
  }
  ```

  `Ack` is `XACK`. `Nack` sends nothing, because a Redis Streams entry is
  not-acknowledged by remaining in the pending entries list, where the
  consumer's own `reclaim_min_idle` and `dead_letter_after` decide what becomes
  of it — the receiver's configured policy, deliberately not the caller's
  choice; the reason is logged. `Keepalive` re-claims the entry for this same
  consumer, resetting its idle time, which is the lease Redis Streams has, and
  reports what `XCLAIM` actually claimed, so an entry already acknowledged is an
  honest "nothing extended" rather than an error.

### Changed

- **`auto_ack = true` settles through that same settler**, so a subscriber that
  acknowledged the entry itself is not acknowledged twice. Automatic
  acknowledgement is now one policy over one mechanism rather than a second path
  to the broker. Behaviour is otherwise unchanged: the entry is still acked
  after delivery returns without error, and only then.
- `$entry_id` is no longer described as the value manual acknowledgement takes,
  because acknowledgement no longer takes anything. The field stays: a Redis
  entry ID identifies the entry independently of acknowledgement — time-ordered,
  unique, what `XPENDING` and every operator's console show — and is worth
  having for logging, correlation, and deduplication.
- `Ack(ctx, id)` remains, for a caller holding an entry ID it obtained some
  other way, and now shares its single `XACK` implementation with the settler.

## v0.6.0 (2026-08-28)

### Added

- `RedisStreamConsumer` now exposes the entry ID to every delivery as the field
  `$entry_id`. Manual acknowledgement (`auto_ack = false` + `Ack(ctx, id)`) needs
  that ID, and nothing in the delivery path carried it: the target sees the topic,
  the payload, and the entry's own fields, none of which is the ID. This matches
  how `vinculum-sqs` hands a receiver's `$receipt_handle` to a manual delete, and
  uses the same `$` prefix reserved for system-generated names. It is added
  regardless of `fields_mode`, which governs the entry's own fields, so the
  delivered map is never empty (it was previously nil when the entry carried no
  fields).

## v0.5.0 (2026-08-03)

### Changed

- Requires `github.com/tsarna/vinculum-wire` v0.5.0, for `wire.IsReservedAttr`. Both
  receivers' decode-error tests now check every `Attrs` key against it. A key that
  collides with one of `DecodeError`'s own fields is dropped by a consumer rather than
  allowed to shadow the fixed field, so its value is silently lost downstream — which is
  what happened to `vinculum-mqtt`'s `Attrs["topic"]`. This module's keys (`channel`,
  `matched_pattern`, `stream`, `entry_id`, `group`, `consumer`) are and always were
  clean; the check is what keeps a future rename from quietly breaking one.

### Added

- Test coverage for a decode failure on a **pattern** subscription, which is the only
  path that populates `Attrs["matched_pattern"]`. The conditional attribute was
  previously never exercised.

- A regression test subscribing to a **short channel name**, covering a go-redis bug that
  `Start()` had no defence against. v9.21.0 changed `PeekPushNotificationName` from a
  peek clamped to what was already buffered into an unconditional `bufio` `Peek(36)`. A
  subscribe confirmation is 29 bytes plus the channel name, so a channel of six
  characters or fewer (or a pattern of four or fewer) produces a frame with no 36th byte;
  nothing more arrives until someone publishes, and the read carries no deadline, so
  `Start()` blocked forever. Fixed upstream in v9.22.0
  ([redis/go-redis#3935](https://github.com/redis/go-redis/issues/3935)), which this
  module now requires.

  Nothing here caught it: the other subscriber tests use longer names, or subscribe to an
  exact channel and a pattern at once, which pipelines two confirmations into the buffer
  and clears 36 bytes between them. The new test uses a single short name, so the
  narrow window between v9.21.0 and v9.22.0 would have failed CI.

## v0.4.0 (2026-07-20)

### Changed

- **BREAKING: deserialize failures are no longer swallowed.** The pub/sub subscriber and
  the stream consumer used to log a warning and pass the **raw bytes** through as the
  message payload when the configured wire format failed to decode. That happened even
  when the caller explicitly configured `wire.JSON`, so there was no way to say "messages
  on this channel must be JSON". A decode failure is now fatal to the message: it never
  reaches the target's `OnEvent`.

  - **Pub/sub**: the message is dropped. Pub/sub has no acknowledgement, so nothing
    accumulates and nothing is redelivered.
  - **Streams**: the entry is **not** `XACK`ed and stays in the pending-entries list.
    Configure `dead_letter_stream` / `dead_letter_after` so a persistently malformed entry
    is moved aside rather than staying pending indefinitely.

  Callers wanting best-effort decoding should use `wire.Auto`, which never fails (it yields
  a `string` for anything it can't parse as JSON). Note that is not an exact replacement:
  the old fallback produced `[]byte`, so a target that type-switches on `[]byte` must be
  adjusted.

- `RedisStreamConsumer.parseEntry` takes a `context.Context` as its first argument, so it
  can record metrics and invoke the decode-error hook. Unexported; no API impact.

- Requires `github.com/tsarna/vinculum-wire` v0.3.0 for the `DecodeError` /
  `DecodeErrorHook` types.

### Added

- `WithDecodeErrorHook(wire.DecodeErrorHook)` on the pub/sub subscriber builder and the
  stream consumer builder. The hook observes a decode failure — it receives the raw
  payload, the error, and the format name, plus the channel and matched pattern (pub/sub)
  or the stream, entry ID, group, and consumer name (streams) — but cannot suppress it.
  nil (the default) means no observer.

  For streams the hook's `Fields` is left nil: fields are accumulated in the same pass
  that decodes the payload, so a partial map would depend on Go's randomized map
  iteration order.

- Deserialize failures are recorded on the error counter with
  `error.type = "deserialize"`. Streams additionally record `error.type = "fields_decode"`
  for a malformed nested `fields` value, which previously failed the entry silently.

## v0.3.1 (2026-06-27)

### Fixed

- **Streams: inbound baggage now reaches `target.OnEvent`.** The stream consumer
  extracted only `traceparent`/`tracestate` from entry fields, dropping the
  `baggage` field the producer already writes, so consumers could not read
  inbound baggage. The consumer now extracts `baggage` too and carries it onto
  the context passed to `OnEvent` (the consumer span remains a new root linked
  to the producer — only baggage rides along), and keeps the `baggage` field out
  of the business `fields` map. `baggage` is also added to the producer's
  reserved-field set.

## v0.3.0 (2026-05-27)

### Changed

- License changed to Apache-2.0

## v0.2.1 (2026-04-23)

### Changed

- **Topic matching routes through `vinculum-bus/topicmatch`** — pubsub publisher channel mapping and subscriber field extraction now honor MQTT 5.0 §4.7.2: filters starting with `+` or `#` no longer match reserved `$`-prefixed topics. Exact and `$`-prefixed patterns are unaffected. Requires vinculum-bus v0.12.0.

## v0.2.0 (2026-04-17)

### Added

- **Pluggable wire format support** — pubsub publisher/subscriber and stream producer/consumer builders now accept `WithWireFormat(wire.WireFormat)` or `WithWireFormatName(name)` to control payload serialization/deserialization. Built-in formats: `auto` (default), `json`, `string`, `bytes`. The default `auto` preserves backward compatibility. Depends on `github.com/tsarna/vinculum-wire` v0.1.0.

### Changed

- **Strings serialize verbatim in auto mode** — the `auto` wire format passes strings through unchanged (not JSON-encoded). Previously, strings were JSON-encoded with quotes. Use `wire_format = "json"` for the old behavior.

### Removed

- **Inline `serializePayload` / `deserializePayload` functions** — replaced by the shared `vinculum-wire` module.
- **`go2cty2go` dependency** — cty conversion now handled by vinculum's `CtyWireFormat` decorator at the config layer.
