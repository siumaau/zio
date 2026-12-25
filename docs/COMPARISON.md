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
| Spawn and await a task | 25903 | 5905 | 9464 | 6463 | 529 | 9704 | 293 |
| Tasks in groups of 1000 | 20592 | 11740 | 14455 | 2181 | 732 | 2264 | 1343 |
| Switches between two tasks | 6658 | 3516 | 6016 | 6546 | 3497 | 6054 | 308 |
| TCP echo, 1 connection | 258 | 244 | 221 | 166 | 163 | 224 | 188 |
| TCP echo, 64 connections | 318 | 322 | 264 | 2089 | 2563 | 2488 | 2500 |
| TCP echo, 512 connections | 283 | 293 | 231 | 2441 | 3366 | 2553 | 2317 |
| 4 KiB cached file reads, 1 task | 318 | 321 | 259 | 285 | 337 | 354 | 2348 |
| 4 KiB cached file reads, 64 tasks | 1947 | 3145 | 1741 | 5748 | 6417 | 3469 | 21282 |

Only runs with an otherwise idle computer before and after count. Differences
below a fifth mean little.
An echo is a message of 64 bytes there and back, with clients and server in the
same runtime.

* Tasks are cheap to start, and switching between them is as fast as in reactor.
* Network throughput is on a par with the others on one thread. On all processors
  it is seven to nine times as high with many connections, which is near reactor
  and behind lalinsky/zio.
* lalinsky/zio is ahead there because it moves tasks that have started to idle
  threads. Here they stay where they started, so more threads run out of work now
  and then. With that turned off (`-Dscheduling=pinned`) it is as fast as this
  project: 3.1 against 3.0 million per second with 512 connections, 2.0 against 1.9
  with 64, where it otherwise has 3.6 and 2.5. These are from longer rounds on a
  computer that was partly busy, so they do not compare with the table.
* Several threads do not help with little to do: a single connection is slower,
  since its two ends run on different threads, and starting tasks takes longer,
  since any thread may take them.
* Other programs that keep all processors busy hurt groups of tiny tasks here more
  than in reactor: then they were several times slower.
* Reads of cached files are fastest without a ring.

Earlier runs led to changes here: 1024 stacks are kept for reuse instead of 64,
waiting tasks are in a futex table in user space, there can be several threads,
and idle ones take tasks that have not started.

## Size

Lines of Zig in `src`, with tests that are kept there: 4500 here, 36800 in
reactor, 86400 in lalinsky/zio. Both of them support more systems and do more.

## Run it

    cd compare
    zig build test -Dbackend=reactor -Doptimize=safe
    zig build bench -Dbackend=lalinsky -Dsingle -Doptimize=fast

This downloads the other runtimes and runs their code.
