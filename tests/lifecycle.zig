//! Races the ends of an operation against one another while descriptors and
//! stacks are reused at once.
//!
//! usage: lifecycle ENTRIES ITERATIONS SEED
//!
//! In each iteration one task receives from a new socket pair while data, a
//! cancel request and a deadline arrive in some order. Checked every time:
//! * There is exactly one outcome, and it is a possible one.
//! * Data is either received or still in the socket, never lost.
//! * Requests that came too late stay pending.
//! * Nothing is left in the kernel, no stack is in use, and nobody has written
//!   to the released stack.
//! The seed determines the schedule. In the `race` scenario the outcome also
//! depends on the clock.
const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;
const zio = @import("zio");
const Ring = zio.Runtime.Ring;

const Scenario = enum {
    data_first,
    /// Data has arrived and was reaped, but the task has not run yet.
    data_before_cancel,
    cancel_before_start,
    /// The operation is in the queue, but the kernel has not seen it.
    cancel_before_submit,
    cancel_first,
    timeout_first,
    race,
};

/// Which code is responsible for the deadline.
const Path = enum { operation, batch, linked };

const Outcome = enum { received, canceled, timeout };

const Receiver = struct {
    path: Path,
    socket: linux.fd_t,
    timeout: Io.Timeout,
    word: u32 = 0,
    data: [32]u8 = undefined,
    len: usize = 0,
    /// A cancel request was pending when the data had been received.
    late_cancel: bool = false,

    fn run(r: *Receiver, io: Io) Outcome {
        // The kernel writes to the stack of this task.
        var buffer: [32]u8 = @splat(0xcc);
        const outcome = r.wait(io, &buffer);
        if (outcome != .received) {
            for (buffer) |byte| check(byte == 0xcc, "data was dropped", .{});
        }
        r.data = buffer;
        r.late_cancel = if (io.checkCancel()) |_| false else |_| true;
        check(!r.late_cancel or outcome != .canceled, "canceled twice", .{});
        return outcome;
    }

    fn wait(r: *Receiver, io: Io, buffer: []u8) Outcome {
        var data = [_][]u8{buffer};
        const operation: Io.Operation = .{ .net_read = .{ .socket_handle = r.socket, .data = &data } };
        const result = switch (r.path) {
            .operation => io.operate(operation) catch return .canceled,
            .batch => io.operateTimeout(operation, r.timeout) catch |err| return switch (err) {
                error.Canceled => .canceled,
                error.Timeout => .timeout,
                else => fail("unexpected error {t}", .{err}),
            },
            .linked => {
                const before = Io.Timestamp.now(io, .awake);
                io.futexWaitTimeout(u32, &r.word, 0, r.timeout) catch return .canceled;
                if (@atomicLoad(u32, &r.word, .acquire) != 0) {
                    r.len = 1;
                    return .received;
                }
                const waited = before.untilNow(io, .awake).nanoseconds;
                check(waited >= r.timeout.duration.raw.nanoseconds, "woken up for no reason", .{});
                return .timeout;
            },
        };
        r.len = (result.net_read catch |err| fail("unexpected error {t}", .{err})).data_len;
        return .received;
    }
};

fn send(io: Io, receiver: *Receiver, socket: linux.fd_t, pattern: []const u8) void {
    if (receiver.path == .linked) {
        @atomicStore(u32, &receiver.word, 1, .release);
        io.futexWake(u32, &receiver.word, 1);
    } else {
        const rc = linux.sendto(socket, pattern.ptr, pattern.len, linux.MSG.NOSIGNAL, null, 0);
        check(rc == pattern.len, "send", .{});
    }
}

/// Sends from another thread, to race with the kernel side of canceling. It
/// spins, because waking it up would take longer than the race.
const Sender = struct {
    io: Io,
    job: Job = undefined,
    state: std.atomic.Value(State) = .init(.idle),

    const State = enum(u8) { idle, busy, quit };
    const Job = struct {
        receiver: *Receiver,
        socket: linux.fd_t,
        pattern: [4]u8,
        delay: u32,
    };

    fn run(s: *Sender) void {
        while (true) switch (s.state.load(.acquire)) {
            .idle => std.atomic.spinLoopHint(),
            .busy => {
                for (0..s.job.delay) |_| std.atomic.spinLoopHint();
                send(s.io, s.job.receiver, s.job.socket, &s.job.pattern);
                s.state.store(.idle, .release);
            },
            .quit => return,
        };
    }

    fn start(s: *Sender, job: Job) void {
        s.job = job;
        s.state.store(.busy, .release);
    }

    fn finish(s: *Sender) void {
        while (s.state.load(.acquire) == .busy) std.atomic.spinLoopHint();
    }
};

const Test = struct {
    rt: *zio.Runtime,
    sender: *Sender,
    io: Io,
    random: std.Random,
    iteration: u32 = 0,
    counts: [@typeInfo(Scenario).@"enum".field_names.len][3][3]u32 = @splat(@splat(@splat(0))),
    late_cancels: u32 = 0,
    recycled: u32 = 0,

    fn step(t: *Test, scenario: Scenario, path: Path) void {
        const io = t.io;
        var sockets: [2]linux.fd_t = undefined;
        check(linux.errno(linux.socketpair(
            linux.AF.UNIX,
            linux.SOCK.STREAM | linux.SOCK.CLOEXEC,
            0,
            &sockets,
        )) == .SUCCESS, "socketpair", .{});
        defer for (sockets) |fd| {
            _ = linux.close(fd);
        };
        const pattern: [4]u8 = @bitCast(t.iteration);

        var receiver: Receiver = .{
            .path = path,
            .socket = sockets[0],
            .timeout = .{ .duration = .{ .clock = .awake, .raw = .fromMicroseconds(switch (scenario) {
                .timeout_first => t.random.uintAtMost(u8, 60),
                .race => t.random.uintAtMost(u8, 60),
                else => 60 * std.time.us_per_s,
            }) } },
        };
        t.checkPoison();
        var future = io.concurrent(Receiver.run, .{ &receiver, io }) catch |err| fail("{t}", .{err});
        var sent = false;
        const outcome: Outcome = switch (scenario) {
            .data_first => outcome: {
                if (t.random.boolean()) t.yield();
                send(io, &receiver, sockets[1], &pattern);
                sent = true;
                break :outcome future.await(io);
            },
            .data_before_cancel => outcome: {
                t.yield();
                send(io, &receiver, sockets[1], &pattern);
                sent = true;
                const scheduler = &t.rt.scheduler;
                while (scheduler.ready.head == null) scheduler.ring.poll(1);
                break :outcome future.cancel(io);
            },
            .cancel_before_start => future.cancel(io),
            .cancel_before_submit => outcome: {
                // Runs after the receiver and before the ring.
                var nothing = io.concurrent(doNothing, .{}) catch |err| fail("{t}", .{err});
                nothing.await(io);
                break :outcome future.cancel(io);
            },
            .cancel_first => outcome: {
                t.yield();
                break :outcome future.cancel(io);
            },
            .timeout_first => future.await(io),
            .race => outcome: {
                for (0..t.random.uintLessThan(u8, 3)) |_| t.yield();
                if (t.random.boolean()) {
                    t.sender.start(.{
                        .receiver = &receiver,
                        .socket = sockets[1],
                        .pattern = pattern,
                        .delay = t.random.uintLessThan(u32, 4000),
                    });
                    sent = true;
                }
                t.spin();
                if (t.random.boolean()) t.yield();
                const outcome = future.cancel(io);
                if (sent) t.sender.finish();
                break :outcome outcome;
            },
        };
        t.poison();

        check(switch (scenario) {
            .data_first, .data_before_cancel => outcome == .received,
            .cancel_before_start, .cancel_before_submit, .cancel_first => outcome == .canceled,
            .timeout_first => outcome == .timeout,
            .race => true,
        }, "{t}/{t}: wrong outcome {t}", .{ scenario, path, outcome });
        check(outcome != .received or sent, "received what was not sent", .{});
        if (scenario == .data_before_cancel) check(receiver.late_cancel, "the cancel request is lost", .{});
        if (path == .operation) check(outcome != .timeout, "timeout without a deadline", .{});
        if (path != .linked) {
            if (outcome == .received) {
                check(std.mem.eql(u8, receiver.data[0..receiver.len], &pattern), "wrong data", .{});
            }
            var rest: [8]u8 = undefined;
            const rc = linux.recvfrom(sockets[0], &rest, rest.len, linux.MSG.DONTWAIT, null, null);
            const left = if (linux.errno(rc) == .SUCCESS) rc else 0;
            const expected: usize = if (sent and outcome != .received) pattern.len else 0;
            check(left == expected, "{t}/{t}: {d} bytes left after {t}", .{ scenario, path, left, outcome });
        }

        const scheduler = &t.rt.scheduler;
        check(scheduler.ring.in_flight == 0, "operations left in the kernel", .{});
        check(scheduler.ring.stats.submitted_ops == scheduler.ring.stats.completed_ops, "counters", .{});
        check(t.rt.live.load(.monotonic) == 0, "stacks left in use", .{});
        check(scheduler.ready.head == null, "tasks left", .{});
        t.counts[@backingInt(scenario)][@backingInt(path)][@backingInt(outcome)] += 1;
        t.late_cancels += @intFromBool(receiver.late_cancel);
        t.iteration += 1;
        progress.store(t.iteration, .monotonic);
    }

    /// Lets other tasks and the ring run.
    fn yield(t: *Test) void {
        t.io.sleep(.zero, .awake) catch unreachable;
    }

    fn yieldTask(t: *Test) void {
        t.yield();
    }

    fn spin(t: *Test) void {
        for (0..t.random.uintLessThan(u32, 4000)) |_| std.atomic.spinLoopHint();
    }

    const poison_size = 32 * 1024;

    /// The part of the last released stack that tasks have used, without the
    /// link the pool keeps at its top.
    fn released(t: *Test) ?[]u8 {
        const free = t.rt.scheduler.stacks.cached orelse return null;
        return free.stack[free.stack.len - poison_size .. free.stack.len - 64];
    }

    fn poison(t: *Test) void {
        @memset(t.released() orelse return, 0xa5);
    }

    fn checkPoison(t: *Test) void {
        t.rt.scheduler.ring.poll(0); // a last chance for late writes
        const memory = t.released() orelse return;
        check(std.mem.allEqual(u8, memory, 0xa5), "write to a released stack", .{});
        t.recycled += 1;
    }

    /// More operations at once than the queue has room for. An operation that
    /// is separated from its deadline would never end. Those without one shift
    /// the others to every position in the queue.
    fn burst(t: *Test) void {
        var receivers: [40]Receiver = undefined;
        var futures: [40]Io.Future(Outcome) = undefined;
        var sleepers: Io.Group = .init;
        for (&receivers, &futures) |*r, *f| {
            if (t.random.boolean()) sleepers.concurrent(t.io, yieldTask, .{t}) catch |err| fail("{t}", .{err});
            r.* = .{ .path = .linked, .socket = -1, .timeout = .{ .duration = .{
                .raw = .fromMicroseconds(t.random.uintAtMost(u16, 500)),
                .clock = .awake,
            } } };
            f.* = t.io.concurrent(Receiver.run, .{ r, t.io }) catch |err| fail("{t}", .{err});
        }
        for (&futures) |*f| check(f.await(t.io) == .timeout, "burst", .{});
        sleepers.await(t.io) catch unreachable;
        t.poison();
    }
};

fn doNothing() void {}

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len != 4) return error.Usage;
    const entries = try std.fmt.parseInt(u16, args[1], 10);
    const iterations = try std.fmt.parseInt(u32, args[2], 10);
    const seed = try std.fmt.parseInt(u64, args[3], 10);

    var rt: zio.Runtime = undefined;
    // One cached stack, so that the released one is the next to be used.
    try rt.init(init.gpa, .{ .ring_entries = entries, .cached_stacks = 1, .stack_size = 256 * 1024 });
    defer rt.deinit();
    var prng: std.Random.DefaultPrng = .init(seed);
    var sender: Sender = .{ .io = rt.io() };
    const thread = try std.Thread.spawn(.{}, Sender.run, .{&sender});
    defer {
        sender.state.store(.quit, .release);
        thread.join();
    }
    var t: Test = .{ .rt = &rt, .sender = &sender, .io = rt.io(), .random = prng.random() };

    const watchdog = try std.Thread.spawn(.{}, watch, .{});
    watchdog.detach();

    const scenarios = std.enums.values(Scenario);
    const paths = std.enums.values(Path);
    while (t.iteration < iterations) {
        const scenario = scenarios[t.random.uintLessThan(usize, scenarios.len)];
        const path = paths[t.random.uintLessThan(usize, paths.len)];
        if (scenario == .timeout_first and path == .operation) continue;
        t.step(scenario, path);
        if (t.iteration % 100 == 0) t.burst();
    }

    const stats = rt.scheduler.ring.stats;
    std.debug.print("entries={d} iterations={d} seed={d}\n", .{ entries, iterations, seed });
    std.debug.print("{s:22} {s:10} {s:>9} {s:>9} {s:>9}\n", .{ "", "", "received", "canceled", "timeout" });
    for (scenarios, t.counts) |scenario, by_path| {
        for (paths, by_path) |path, c| {
            std.debug.print("{t:22} {t:10} {d:9} {d:9} {d:9}\n", .{ scenario, path, c[0], c[1], c[2] });
        }
    }
    std.debug.print("late cancel requests kept: {d}, stacks checked: {d}, forced submits: {d}, " ++
        "operations: {d}, cancels: {d}\n", .{
        t.late_cancels, t.recycled, stats.forced_submits, stats.completed_ops, stats.cancels,
    });
    check(entries > 32 or stats.forced_submits != 0, "the queue was never full", .{});
    if (iterations >= 10_000) for (paths) |path| {
        const c = t.counts[@backingInt(Scenario.race)][@backingInt(path)];
        check(c[0] != 0 and c[1] != 0 and (c[2] != 0 or path == .operation), "a race was one-sided", .{});
    };
}

/// Outlives `main`, like the thread that watches it.
var progress: std.atomic.Value(u32) = .init(0);

/// Each iteration takes well under a millisecond.
fn watch() void {
    var last: u32 = std.math.maxInt(u32);
    while (true) {
        const now = progress.load(.monotonic);
        if (now == last) fail("no progress in iteration {d}", .{now});
        last = now;
        _ = linux.nanosleep(&.{ .sec = 20, .nsec = 0 }, null);
    }
}

fn check(ok: bool, comptime format: []const u8, args: anytype) void {
    if (!ok) fail(format, args);
}

fn fail(comptime format: []const u8, args: anytype) noreturn {
    std.debug.panic("lifecycle: " ++ format, args);
}
