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
| Spawn and await a task | 25087 | 4421 | 7149 | 658 | 8028 | 83 |
| Tasks in groups of 1000 | 20584 | 9764 | 12309 | 773 | 2480 | 1319 |
| Switches between two tasks | 662 | 2955 | 4909 | 2969 | 4763 | 142 |
| TCP echo, 1 connection | 205 | 193 | 178 | 63 | 174 | 110 |
| TCP echo, 64 connections | 251 | 242 | 197 | 941 | 1440 | 1063 |
| TCP echo, 512 connections | 216 | 206 | 167 | 2013 | 1709 | 1351 |
| 4 KiB cached file reads, 1 task | 156 | 157 | 132 | 163 | 193 | 2081 |
| 4 KiB cached file reads, 64 tasks | 856 | 1825 | 697 | 2717 | 1151 | 11741 |

The computer was busy with other work, so differences below a third mean
little. An echo is a message of 64 bytes there and back, with clients and server
in the same runtime.

* On one thread, network throughput is on a par with the others.
* With many connections, runtimes that use all processors do four to nine
  times as much. This project uses one.
* Switching between tasks is slow here, because waking one is a system call. A
  futex table in user space would avoid that.
* Reads of cached files are fastest without a ring.

The first run showed groups of 1000 tasks at 107 instead of 20584. Only 64
stacks were kept for reuse. The default is now 1024.

## Size

Lines of Zig in `src`, with tests that are kept there: 3100 here, 36800 in
reactor, 86400 in lalinsky/zio. Both of them support more systems and do more.

## Run it

    cd compare
    zig build test -Dbackend=reactor -Doptimize=safe
    zig build bench -Dbackend=lalinsky -Dsingle -Doptimize=fast

This downloads the other runtimes and runs their code.
