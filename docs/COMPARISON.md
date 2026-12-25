# Comparison with other runtimes

Measured on 2026-12-25 with Zig 0.17.1 on Linux 7.3, x86_64, by the package in
[`compare`](../compare). The other runtimes are pinned there:

* [lalinsky/zio](https://github.com/lalinsky/zio) 0.20.1, commit `15801c16`
* [reactor](https://github.com/pedronaugusto/reactor) 0.10.4, commit `adf08ab6`
* `std.Io.Threaded` of Zig 0.17.1

## Upstream tests

The 54 tests of `std.Io`, unmodified, in ReleaseSafe and without a network. One
test is skipped by its authors and one needs the Internet.

| Runtime | Pass | Skipped | Other |
|---|---|---|---|
| this project | 52 | 2 | |
| `Io.Threaded` | 52 | 2 | |
| reactor | 52 | 2 | |
| lalinsky/zio | 49 | 2 | 3 |

The three of lalinsky/zio, the same with one and with several executors:

* `memory mapping`: not implemented, panics on purpose.
* `listen on a unix socket, pass file descriptor`: control data of a stream
  writer is not sent.
* `tasks spawned in group after Group.cancel are canceled`: hangs. A task that
  blocks cancelation calls `Group.async` on a canceled group. The new task then
  runs inline, and under the protection of its caller.

## Speed

Thousands per second in ReleaseFast, higher is better. Median of three runs,
each the median of seven rounds. "1" is a configuration with one scheduler
thread, the default of this project; "n" is one per processor, of which there
were 32.

| | this project 1 | lalinsky 1 | reactor 1 | this project n | lalinsky n | reactor n | Threaded |
|---|---|---|---|---|---|---|---|
| Spawn and await a task | 25633 | 5787 | 9555 | 19044 | 629 | 9773 | 309 |
| Tasks in groups of 1000 | 18498 | 11836 | 15427 | 1500 | 709 | 2635 | 1670 |
| Switches between two tasks | 7091 | 3691 | 6152 | 7172 | 3504 | 6204 | 334 |
| TCP echo, 1 connection | 262 | 247 | 228 | 148 | 142 | 224 | 204 |
| TCP echo, 64 connections | 310 | 328 | 271 | 1761 | 2394 | 2471 | 2489 |
| TCP echo, 512 connections | 284 | 298 | 241 | 2284 | 3249 | 2636 | 2681 |
| 4 KiB cached file reads, 1 task | 289 | 276 | 264 | 290 | 333 | 342 | 2430 |
| 4 KiB cached file reads, 64 tasks | 1921 | 3995 | 1588 | 4850 | 5585 | 3491 | 22470 |

The computer was busy with other work, so differences below a third mean little.
An echo is a message of 64 bytes there and back, with clients and server in the
same runtime.

* Tasks are cheap to start, and switching between them is as fast as in reactor.
* Network throughput is on a par with the others on one thread, and near them on
  all processors, where it is about eight times as high with 512 connections.
* Several threads do not help with little to do: a single connection is slower,
  since its two ends run on different threads, and starting many tiny tasks is
  far slower, since each may wake up another thread.
* Reads of cached files are fastest without a ring.

Earlier runs led to changes here: 1024 stacks are kept for reuse instead of 64,
waiting tasks are in a futex table in user space, and there can be several
threads.

## Size

Lines of Zig in `src`, with tests that are kept there: 4100 here, 36800 in
reactor, 86400 in lalinsky/zio. Both of them support more systems and do more.

## Run it

    cd compare
    zig build test -Dbackend=reactor -Doptimize=safe
    zig build bench -Dbackend=lalinsky -Dsingle -Doptimize=fast

This downloads the other runtimes and runs their code.
