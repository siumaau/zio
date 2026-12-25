# Plan: an evented `std.Io` for Zig

Status: M0 to M6 are implemented and reviewed. The upstream suite passed 1000
times each in Debug and ReleaseSafe. CI passes on Linux 7.0, on x86_64
and aarch64. Where the code differs from the first proposal, this text was
updated.
Baseline: Zig 0.17.1, Linux on x86_64 and aarch64. std paths are relative to `lib/std`.

## Goal

A small, dependency-free runtime that implements `std.Io` on io_uring, held to
the upstream Zig test suite with no hidden skips. Code written against `std.Io`
should run on it unchanged.

Existing projects already cover the general case: lalinsky/zio (0.17, several
platforms) and pedronaugusto/reactor (io_uring, epoll, kqueue, IOCP). If the
goal is only to have a working runtime, use one of them instead.

## Scope of 0.1

In: tasks, groups, cancellation, synchronization, timers, batches, files, TCP,
UDP, Unix sockets with descriptor passing, and name resolution.

Out: epoll and other platforms, work stealing, any public API
beyond `std.Io`, our own DNS resolver, and performance promises.

## Architecture

| Topic | Decision |
|---|---|
| Base | New code. `Io/Uring.zig` is a reference only: it does not compile in 0.17.1 (`Io/Uring.zig:2405`, `:2528`) and its TCP slots are stubs. |
| Scheduler | One thread, one ring, cooperative stackful fibers, for each worker. Own context switch, because that of `std.Io.fiber` in 0.17.1 loses registers in optimized builds (ziglang/zig#37728 on Codeberg). |
| Workers | One by default, because programs may rely on tasks that run one at a time. A fiber never moves to another thread: compilers may keep the address of a thread-local variable across a switch, and operations belong to a ring. So only the thread of a fiber touches it, and others send messages to its scheduler, for which they need a system call only while that is asleep. |
| Placement | Until a task starts, any worker may take it: it is offered, and one sleeping worker at a time is summoned to search, as in the scheduler of Go. When it is about to start, it is sent to another worker if that one has fewer tasks. So tasks that wait are spread, and small ones that compute stay together. A task that has started does not move, even if its worker is busy with another one. |
| End of a task | Announced by the next fiber, when the stack is not in use anymore, since the awaiter may run on another thread and release it. |
| Caller | The thread that calls `init` becomes the main fiber, as in `Io/Uring.zig`. |
| Foreign threads | Everything but tasks works from any thread. Futexes work across threads; other calls are passed to an embedded `Io.Threaded`, except batches and connecting with a timeout, which it does not implement correctly. `async` runs eagerly, `concurrent` is unavailable, and awaiting a task or a group, adding to a group with tasks, or using a batch with pending operations of the owner thread panics. |
| Stacks | Configurable, default 16 MiB of reserved address space, committed on demand, with a guard region of 1 MiB, a pool and a cap on live stacks. Overflow is fatal, unless a function in a build without stack probes has a frame larger than the guard. |
| Stack exhaustion | `async` runs the function eagerly; `concurrent` returns `ConcurrencyUnavailable`. |
| Futex | Tasks wait in a table in user space, so waking one usually takes no system call. Other threads, and tasks with a timeout, wait in the kernel, the latter with `FUTEX_WAIT` in the ring, which needs Linux 6.7. Each bucket of the table counts them. Foreign threads never touch the ring: they hand over the tasks they wake. A deadline is a linked timeout, and both entries are reserved together so that they enter the kernel in one submit. If the kernel stops between them for lack of memory, the operation is canceled. |
| Cancellation | Per-task state: pending, delivered, protected. Buffers and stacks are released only after the original operation's own completion arrives, not the cancel request's. A successful completion that races a cancel is kept. |
| Blocking calls | Run on threads of the embedded `Io.Threaded` while the fiber is parked. The limit on threads is soft: a call that has waited 10 ms tries to add a thread, since blocked calls may depend on one another. If none can be started, the call fails with `SystemResources`, or `-ENOMEM` for a device control; slots that cannot report it block the scheduler. |
| Name resolution | Offloaded as a whole. It fills a queue of its own, from which the results are passed on, because `Io.Threaded` does not find waiting tasks in the table. |
| Kernel support | Opcodes are probed in `init`, which fails with a clear error. |
| Slot status | A comptime table marks every vtable slot `native`, `direct` or `offloaded`; see `SLOTS.md`, which the build checks. |

### Slots that must switch together

`Io.Threaded` blocks the OS thread in futex waits and sleeps, keeps cancel state
in a thread-local, and owns the layout of its handles. Once fibers run, these
cannot be delegated to it:

- Tasks: `async`, `concurrent`, `await`, `cancel`, the four `group*` slots.
- Cancellation: `recancel`, `swapCancelProtection`, `checkCancel`.
- Parking: `futexWait`, `futexWaitUncancelable`, `futexWake`, `sleep`.
- Operations: `operate`, `batchAwaitAsync`, `batchAwaitConcurrent`,
  `batchCancel`. They may follow the first three families, but must never reach
  a blocking delegate on the scheduler thread.

`netAccept` and `netConnect*` must be native before any network test runs.
Most directory, metadata and process slots are offloaded; `SLOTS.md` lists each.

### Batches

After an error, even one returned before anything was waited for, and after `awaitAsync`, callers may drop a batch without
canceling it; `Io.operateTimeout` and an upstream test do. Operations are
therefore withdrawn from the kernel before returning in these cases, and queued
again. The upstream test happens to pass without this on ext4, but not on tmpfs.

## Tests

- `tests/upstream/`: pristine copies of `Io/test.zig` (31 tests) and
  `Io/net/test.zig` (22), pinned to a tag and hash, with Zig's MIT license.
  Adaptations are generated by a checked-in script.
- The backend is injected as a comptime constant, because upstream tests capture
  `io` from inner functions. Backends whose `Io` is only known at run time get
  a forwarding vtable.
- Each test runs in its own process with a watchdog and a leak check.
- Expected results live in a manifest. Any unexpected skip fails, including
  skips caused by `NetworkDown` and `ConcurrencyUnavailable`.
- Upstream skips its basic TCP test unconditionally. We keep that skip and add
  an enabled counterpart that must pass.
- The upstream DNS test needs a public server and may be skipped. A test of our
  own for local names is mandatory.
- 72 tests are ported from lalinsky/zio, with attribution. Not ported:
  reactor's lost-cancel regressions, which reach into its scheduler;
  shakedown's checks; and `Io/Threaded/test.zig`, whose portable cases have
  counterparts in `tests/own`.
- Our code stays Apache-2.0. MIT sources are listed in `NOTICE`.

## Milestones

| # | Work | Exit criterion |
|---|---|---|
| M0 | Harness | On `Io.Threaded`: 52 pass, 1 documented skip, and the TCP counterpart passes. A fully delegating vtable gives the same result. |
| M1 | Lifecycle spike | Two fibers, a socketpair and an 8-entry ring. Receive races send, timeout and cancel while descriptors and stacks are recycled at once. 100,000 seeded iterations with exactly one outcome each, no outstanding operations, leaks or hangs. |
| M2 | Task core | Task, cancellation and parking families native. The `Io/test.zig` cases for them pass, plus alignment, stack exhaustion, and foreign-thread wait and wake tests. |
| M3 | Operations and files | `operate` and batches native. All 31 `Io/test.zig` tests pass, also with a tiny ring. |
| M4 | Network | 21 of 22 upstream network tests and the TCP counterpart pass. |
| M5 | Remaining slots | No temporary delegate left. A timer keeps firing while an offloaded call blocks. |
| M6 | 0.1 | Fault injection and a cancel sweep pass. The suite passes 1000 times in Debug and ReleaseSafe with zero leaks. License audit done. |

Alongside M1, without blocking it: run the same suite against lalinsky/zio and
reactor in a sandbox. The results show where a new runtime adds value. See
[COMPARISON.md](COMPARISON.md).

Several workers were added after M6, and that idle ones take tasks that have not
started. After 0.1: an epoll fallback.

## Risks

1. Memory reused while the kernel still references it. M1 targets this first.
2. Lost wakeups between completion, cancel and wake.
3. The project duplicates existing work. The comparison run informs this.
4. `std.Io` changes between Zig releases. Pin one version per release.
5. Large stack frames in std code. Tested with guard-page faults in a child
   process.
6. io_uring disabled in containers. CI fails instead of skipping.
7. ThreadSanitizer may not understand switched stacks. Unverified, so it is not
   an exit criterion.

## Decisions for the owner

| Question | Default |
|---|---|
| Build our own, or adopt an existing runtime? | Build our own. |
| Project name? | `zio`, like lalinsky/zio. Zig tells packages apart by their fingerprint. |
| Minimum kernel? | Linux 6.7. An older target changes the futex design. |
| Main workload? | Network services with some file work. |
