# zio

An event-driven implementation of `std.Io` for Zig 0.17.1 on Linux. Tasks are
fibers on one thread or, on request, on several, and waiting is done by io_uring. It has no dependencies
and no API of its own: code written against `std.Io` runs on it unchanged, within the limits
below.

Status: experimental. Not to be confused with
[lalinsky/zio](https://github.com/lalinsky/zio), which has the same name. Zig
tells the packages apart by their fingerprint, and a program can use both. See
the [comparison](docs/COMPARISON.md) with it and others.

## Use

```zig
const zio = @import("zio");

pub fn main(init: std.process.Init) !void {
    var runtime: zio.Runtime = undefined;
    try runtime.init(init.gpa, .{ .environ = init.minimal.environ });
    defer runtime.deinit();
    const io = runtime.io();

    var future = try io.concurrent(work, .{io});
    try future.await(io);
}
```

[examples/http.zig](examples/http.zig) is an HTTP server to start your own from:
`zig build example-http -- --port=8080`. It has time limits, a limit on
connections, ends in order on SIGTERM, and uses `std.Io.Threaded` where io_uring
is not available. [examples/echo.zig](examples/echo.zig) is as small as possible.

## Requirements

* Zig 0.17.1. `std.Io` changes between releases.
* Linux 6.7 or later with io_uring enabled. Many container sandboxes disable
  it, and then `init` returns `error.PermissionDenied`.
* x86_64 or aarch64.

## What to know

* By default all tasks run on the thread that calls `init`, one at a time, and
  switch only inside calls to the `Io`. A long computation stalls the others.
* With `.workers = n` in the options, tasks run on n threads. Then they run at the
  same time, and must protect what they share, for example with `Io.Mutex`. A new
  task is run by whichever thread has time. Then it stays there, so a long
  computation still stalls the tasks that started on the same thread.
* `runtime` must not move after `init`, and a thread can have one at a time.
* Other threads may use the same `Io`: mutexes, events and queues work between
  them and tasks. There, `async` runs its function at once, and `concurrent`
  returns `error.ConcurrencyUnavailable`. Futures, groups with tasks, and
  batches with pending operations belong to the threads of the runtime if they
  were started there. Using them on another one panics.
* Everyone who uses a mutex, event or queue must use it through the `Io` of the
  same runtime. Waking through another `Io`, or with the system call, does not
  reach the tasks. Other threads must be done with the `Io` before `deinit`.
* Each task has a stack of 16 MiB of address space by default. Only what is
  touched takes memory. Overflow hits a guard region of 1 MiB and crashes the
  program. In ReleaseFast and ReleaseSmall, which do not probe the stack, a
  function with an even larger frame could step over it.
* Beyond `max_tasks`, `async` runs its function at once and `concurrent` returns
  `error.ConcurrencyUnavailable`. A cancel request for a task that runs others
  this way is delivered to each of them, unless the task is protected.
* Sockets, pipes, reading and writing files, timers, and waiting for processes
  use the ring. What it cannot do, such as opening files and looking up names,
  runs in `std.Io.Threaded` on other threads. [docs/SLOTS.md](docs/SLOTS.md) has
  the full list. If no thread can be started, such calls return
  `error.SystemResources`, or `-ENOMEM` for a device control. The few that cannot
  report it block the runtime.
* Sending files over sockets directly is not implemented, as in
  `std.Io.Threaded`. `std` falls back to copying.
* When a disk is full, io_uring may write a part of the data to a file without
  moving its position (on Linux 6.7 to 7.4 at least), so that the next write would overwrite
  it. The runtime then moves the position itself.
* Canceling an operation waits until the kernel has let go of it. If it
  succeeded in the meantime, the result is kept, and the request stays pending
  for the next cancelation point.

## Tests

`zig build test` runs everything. Parts of it:

| Step | |
|---|---|
| `test-upstream` | The tests of `std.Io` from the Zig repository, [unmodified](tests/upstream). Upstream skips one of the 53 unconditionally; it is run here as an additional test. |
| `test-own` | Tests of this project, and 72 adapted from lalinsky/zio, some from Go: threads, exhaustion, failing system calls, and canceling a program at each of its calls. |
| `test-random` | Random programs, run here and on `std.Io.Threaded`, which must have the same results: files, names, tasks, canceling, queues, locks, connections, batches. `-- --seconds=`, `--seed=`, `--max_tasks=` |
| `test-https` | Requests over TLS to the server of OpenSSL, whose command must be installed. Not part of `test`. |
| `test-lifecycle` | Data, cancel requests and deadlines racing one another, with stacks and descriptors reused at once. `-Diterations`, `-Dentries`, `-Dseed` |
| `test-fatal` | Mistakes that must stop the program. |
| `test-own -Dworkers=4` | The same, or `test-upstream`, with several threads. Every task then starts on another one than the task that started it, or with `-Dplacement=balanced` where it would in a program. |
| `soak` | An HTTP service made of `std.http`, with clients that check every byte, stall, hang up, send garbage or are canceled, and a server that is shut down under load. Not part of `test`. `-- --seconds=`, `--workers=`, `--clients=`, `--seed=` |
| `test-example` | The HTTP example as a process of its own: answers, limits, and its end, also without io_uring. |
| `test-harness` | Whether the above would notice: known good and known bad subjects. |

Each test runs in a process of its own, which must not hang, leak memory or
leave descriptors open. An unexpected skip is a failure. Arguments for the
runner go after `--`: `--filter=`, `--repeat=`, `--timeout=`, `--jobs=`,
`--cwd=`.

`-Dlibc` links the tests with libc.

Every night the tests run on Linux 6.7, 6.12, 6.18 and 7.4 in virtual machines
([tools/kernel.sh](tools/kernel.sh)), and the HTTP service for an hour, with a new
seed each time. The service also runs on a network that loses, repeats and
reorders packets, and random programs run for 20 minutes.

## Known problems in std

* `std.http.Client` of Zig 0.17.1 keeps a connection for reuse although sending a
  request on it failed or was canceled halfway. The next request on it then gets
  a wrong answer. This happens with every `Io`. Before `Request.deinit`, set
  `request.connection.?.closing = true` if anything went wrong. `Client.fetch`
  does not do that, so do not cancel it if the client is used again.
  [#30165](https://codeberg.org/ziglang/zig/issues/30165) fixed this only for a
  failure to receive the head of the response.
* `std.http.Client.fetch` of Zig 0.17.1 panics, or worse without safety checks, if
  the connection fails or the task is canceled while the body arrives. This too
  happens with every `Io`. Use `Client.request`, as in
  [tests/https.zig](tests/https.zig). Reported as
  [#36296](https://codeberg.org/ziglang/zig/issues/36296) and
  [#37616](https://codeberg.org/ziglang/zig/issues/37616), still open.
* `std.Io.Threaded` of Zig 0.17.1 crashes when a batch receives datagrams on
  several sockets, and some of them have arrived already. This runtime does not.
  Probably [#36190](https://codeberg.org/ziglang/zig/issues/36190), which is fixed
  on the master branch of Zig, but not in 0.17.1.
* `std.Io.Threaded` of Zig 0.17.1 can end a wait with a timeout up to 1 ms early,
  because it rounds the time left down to milliseconds. This runtime does not.

The state of the reports is that of 2026-12-25. Check them when updating Zig.

## License

Apache-2.0. Some of the tests come from other projects under the MIT and BSD
licenses, see [NOTICE](NOTICE).
