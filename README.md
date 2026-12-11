# ringb-rs

A bounded lock-free multi-producer multi-consumer ring buffer, plus a blocking
wrapper. Rust port of [`ntringb.h`](https://github.com/sadhbh-c0d3/lock-free/blob/main/lock-free-ring-buffer/include/ntringb.h): 
synchronous begin/commit calls
and a polling (coroutine-style) protocol.

<img src="./docs/PipelineMeasurements.png">

## Contents

- `src/ringb.rs` — `RingB`, `RingBWritePos`, `RingBReadPos`, `RingBStream`,
  `RingBStreamReader`, `RingBStreamWriter`.
- `src/softringb.rs` — `SoftRingBStream`, adding a synchronous parking wait.
- `testing/ringb.rs` — unit, polling-protocol, and SPSC/SPMC/MPSC/MPMC tests.

## How `RingB` works

`RingB<N>` holds four `AtomicIsize` sequence numbers in a `repr(C)`
cache-line-aligned struct. `N` must be a power of two; `N - 1` masks the
sequence number to a slot (`current_pos & (N - 1)`). Positions start at `-1`.
Slots must not retain values between reads; the stream layer uses
`[Option<T>; N]`, leaving `None` after a take.

Two independent cursors reserve positions; two others say which positions are
actually committed:

| Field           | Role                                                        |
| --------------- | ----------------------------------------------------------- |
| `next_write_pos` | Next producer reservation (`fetch_add`, monotonic).         |
| `last_write_pos` | Highest contiguous committed write.                         |
| `next_read_pos`  | Next consumer reservation (`fetch_add`, monotonic).         |
| `last_read_pos`  | Highest contiguous committed read.                          |

`RingBWritePos::new` / `RingBReadPos::new` create per-thread cursors pointing at
a shared `RingB`. Each producer thread gets its own writer; each consumer its
own reader. One producer reserves a slot, writes it, then commits; consumers
are symmetric. Earlier positions committed later never overtake: a commit only
advances `last_write_pos` / `last_read_pos` when every earlier reservation has
already committed, via a `Release` CAS loop / `compare_exchange`. Committed
order equals reservation order. Atomics use `Acquire` / `Release`.

## Blocking protocol

`RingBStream<T, N>` shares `[Option<T>; N]` + `RingB` behind an `Arc`. It is
`Send + Sync` for `T: Send`. `reader()` / `writer()` create handles owning a
single cursor; handles are per-thread and not `Send`.

- `writer.push(value)` / `reader.pop()` block until ready.
- `writer.try_push(value)` returns `false` when full; it reserves with a CAS.
- `reader.try_pop()` returns `None` when empty; it reserves with a CAS.
- `pop` takes the value out (`Option::take`, leaves `None`); `push` writes
  `Some(value)`. Sound for non-`Copy` `T`, no `T: Default`.
- Blocking `push` / `pop` use the polling protocol + `spin_until` (spin
  briefly, then sleep 500 ns).

## Polling protocol

Mirrors `ntringb_poll_*`. Reserve a position, poll readiness, touch the slot,
poll commit. **A reserved position must eventually be committed; it cannot be
un-reserved** or the ring stalls.

Write:

```rust
let pos = writer.poll_begin_write();   // reserve; returns slot index
if writer.poll_write_ready() {         // slot free to overwrite
    // *slot_mut(pos) = value;
    if writer.poll_commit_write() {    // false while an earlier writer lags
        // committed
    } else { /* retry poll_commit_write */ }
}
```

Read:

```rust
let pos = reader.poll_begin_read();    // reserve; returns slot index
if reader.poll_read_ready() {          // slot holds committed data
    // value = slot(pos).take();
    if reader.poll_commit_read() {     // false while an earlier reader lags
        // committed
    } else { /* retry poll_commit_read */ }
}
```

Readiness checks:

- `poll_write_ready`: `last_read_pos - current_write_pos + 1 + N > 0`
  (space exists; i.e. `available_write() > 0`).
- `poll_read_ready`: `last_write_pos - current_read_pos + 1 > 0`
  (committed data at the reserved position).
- `poll_commit_write` / `poll_commit_read`: one attempt to advance
  `last_write_pos` / `last_read_pos`; retry while `false`. Earlier reservations
  must commit first.
- `poll_begin_*` reserves immediately; on an empty read or full write it may
  block (via `park_until` in `SoftRingBStream`, or spin in `RingBStream`)
  until `poll_*_ready`. On a full/empty ring `try_push` / `try_pop` fail
  fast instead.

## `SoftRingBStream`

A `RingBStream` plus synchronous parking. `push` / `pop` drive the poll
protocol. `park_until(op, queue, count)`:

1. Spin-poll `op()` up to `RINGB_POLL_RETRIES` (64); return when `true`.
2. Push `thread::current()` onto `queue`; `count.fetch_add(1)`.
3. `thread::park_timeout(RINGB_PARK_TIMEOUT)` (500 ns); recheck `op()`.
4. Return when `op()` returns `true`.

Matching `awaiting_read` / `awaiting_write` (`SegQueue<thread::Thread>`) and
`awaiting_read_count` / `awaiting_write_count` (`AtomicUsize`) hold parked
threads. Committers call `notify_one`, which checks the opposite `*_count`;
if it is above `SOFT_MAX_RINGB_WAITING_{READ,WRITE}` (both `0`, i.e. wake
whenever anyone waits), it pops one waiter, `fetch_sub`s, and `unpark`s it.
`push` then wakes readers; `pop` wakes writers. `try_push` / `try_pop`, when
successful, wake the matching side too. The park timeout is a safety net for
a missed notification. `park_until` is called for `poll_write_ready`, then
`poll_commit_write` — and symmetrically `poll_read_ready`, `poll_commit_read`
— i.e. waits for slot space / data, then in-order commit. `try_push` /
`try_pop`-style callers can fail fast without parking.

## Tests

```sh
cargo test                       # 11 tests
cargo test --features print-timings
```

The throughput test prints per-iteration timings (behind `print-timings`) and
summary `min` / `p5` / `median` / `p95` / `max`, for SPSC, SPMC, MPSC, MPMC.
Every produced item is consumed exactly once, all items are distinct, and the
received set equals the produced set. `RingB`, `RingBStream`, and
`SoftRingBStream` are re-exported at the crate root.

## Bench
Below is the snapshot of the `cargo bench` results on MacBook Air M2.

Pipeline uses two ring-buffers: thread A stamps current time and writes new
items to first ring-buffer, then thread B picks them up, stamps current time and
pushes into second ring-buffer, and then thread C picks them up and stamps
current time. The `created -> C` show total pipeline time including item creation.
Results show that first hop took ~124ns, and second hop took ~84ns, while whole
pipeline took 290ns, which includes item creation and `begin_write()` on first
ring-buffer.

We need to understand that in real world scenarios, the time intervals between
items are higher: before first thread writes an item, it needs to process some
input, and that takes some amount of time. Then once second thread receives
item, it needs to take some time to process it, say analyse the message, and
that also takes some amount of time. Here in this benchmark we don't have these
"busy" delays between each item, and we pass the item straight to next stage, so
the results may not reflect best the real world scenarios.

Also these results were collected on MacBook Air M2, which isn't exactly
low-latency hardware.

```
=== Pipeline Scenario 1: read X then write Y: 16777216 items ===
created -> A writes X: p5=41ns p25=41ns median=42ns p75=41ns p95=83ns
A writes X -> B writes Y: p5=84ns p25=125ns median=124ns p75=125ns p95=167ns
B writes Y -> C receives Y: p5=83ns p25=83ns median=84ns p75=125ns p95=125ns
created -> C receives Y: p5=250ns p25=250ns median=290ns p75=292ns p95=333ns

=== Pipeline Scenario 2: begin write Y, read X, commit Y: 16777216 items ===
created -> A writes X: p5=41ns p25=41ns median=42ns p75=41ns p95=83ns
A writes X -> B writes Y: p5=83ns p25=83ns median=84ns p75=125ns p95=125ns
B writes Y -> C receives Y: p5=83ns p25=83ns median=84ns p75=84ns p95=125ns
created -> C receives Y: p5=208ns p25=208ns median=250ns p75=250ns p95=250ns
     Running benches/ringb_stream.rs (target/release/deps/ringb_stream-e1b3906bed337448)
note: THREAD_AFFINITY_POLICY not supported (kern_return=46); using USER_INTERACTIVE QoS
note: THREAD_AFFINITY_POLICY not supported (kern_return=46); using USER_INTERACTIVE QoS

=== RingB Scenario: 2 Threads ===
writer: 16777216 items in 880921584 ns total, 52.51 ns/item
reader: 16777216 items in 880935458 ns total, 52.51 ns/item
     Running benches/ringb_stream4.rs (target/release/deps/ringb_stream4-654fcde151d58a5b)
note: THREAD_AFFINITY_POLICY not supported (kern_return=46); using USER_INTERACTIVE QoS
note: THREAD_AFFINITY_POLICY not supported (kern_return=46); using USER_INTERACTIVE QoS
note: THREAD_AFFINITY_POLICY not supported (kern_return=46); using USER_INTERACTIVE QoS
note: THREAD_AFFINITY_POLICY not supported (kern_return=46); using USER_INTERACTIVE QoS

=== RingB Scenario: 4 Threads ===
reader0: 8388608 items in 1306871125 ns total, 155.79 ns/item
reader1: 8388608 items in 1306977959 ns total, 155.80 ns/item
writer0: 8388608 items in 1306760125 ns total, 155.78 ns/item
writer1: 8388608 items in 1306706042 ns total, 155.77 ns/item
```
