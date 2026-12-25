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
thread, the only one this project has; "n" is one per processor, of which there
were 32.

| | this project | lalinsky 1 | reactor 1 | lalinsky n | reactor n | Threaded |
|---|---|---|---|---|---|---|
| Spawn and await a task | 21040 | 4582 | 7350 | 545 | 7339 | 35 |
| Tasks in groups of 1000 | 18821 | 9825 | 12202 | 378 | 2352 | 883 |
| Switches between two tasks | 5472 | 2942 | 4719 | 2906 | 4773 | 116 |
| TCP echo, 1 connection | 187 | 182 | 163 | 41 | 163 | 96 |
| TCP echo, 64 connections | 223 | 223 | 186 | 562 | 1035 | 885 |
| TCP echo, 512 connections | 197 | 178 | 161 | 1267 | 1294 | 1049 |
| 4 KiB cached file reads, 1 task | 150 | 176 | 131 | 133 | 147 | 1928 |
| 4 KiB cached file reads, 64 tasks | 724 | 1921 | 644 | 1851 | 668 | 8344 |

The computer was busy with other work, which slows down runtimes with many
threads the most, and differences below a third mean little. An echo is a message
of 64 bytes there and back, with clients and server in the same runtime.

* Tasks are cheap to start, and switching between them is as fast as in reactor.
* On one thread, network throughput is on a par with the others.
* With many connections, runtimes that use all processors do three to seven
  times as much. This project uses one.
* Reads of cached files are fastest without a ring.

An earlier run led to two changes here. Groups of 1000 tasks went from 107 to
about 20000 by keeping 1024 stacks for reuse instead of 64, and switches from 662
to about 5500 by keeping waiting tasks in a futex table in user space.

## Size

Lines of Zig in `src`, with tests that are kept there: 3600 here, 36800 in
reactor, 86400 in lalinsky/zio. Both of them support more systems and do more.

## Run it

    cd compare
    zig build test -Dbackend=reactor -Doptimize=safe
    zig build bench -Dbackend=lalinsky -Dsingle -Doptimize=fast

This downloads the other runtimes and runs their code.
