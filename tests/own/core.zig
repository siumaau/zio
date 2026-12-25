//! Tasks, cancellation, parking and other threads.
const std = @import("std");
const linux = std.os.linux;
const Io = std.Io;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectError = testing.expectError;
const zio = @import("zio");
const backend = @import("backend");
const io = backend.io;
const util = @import("util.zig");

// Tasks

test "over-aligned arguments and results" {
    const Big = struct { x: u8 align(4096) };
    const S = struct {
        fn f(a: Big, b: u8) Big {
            std.debug.assert(@intFromPtr(&a) % 4096 == 0);
            return .{ .x = a.x + b };
        }
    };
    var future = try io.concurrent(S.f, .{ .{ .x = 1 }, 2 });
    try expectEqual(3, future.await(io).x);
}

test "large arguments and results" {
    const Array = [100_000]u8;
    const S = struct {
        fn f(a: Array) Array {
            var b = a;
            std.mem.reverse(u8, &b);
            return b;
        }
    };
    var a: Array = undefined;
    for (&a, 0..) |*x, i| x.* = @truncate(i *% 7);
    var future = io.async(S.f, .{a});
    const b = future.await(io);
    std.mem.reverse(u8, &a);
    try testing.expectEqualSlices(u8, &a, &b);
}

test "deep recursion in a task" {
    const S = struct {
        fn f(depth: u32) u64 {
            var frame: [4096]u8 = undefined;
            std.mem.doNotOptimizeAway(&frame);
            return if (depth == 0) 0 else 1 + f(depth - 1);
        }
    };
    var future = try io.concurrent(S.f, .{2000}); // 8 MiB of stack
    try expectEqual(2000, future.await(io));
}

test "thousands of tasks" {
    const S = struct {
        fn f(n: *u32) Io.Cancelable!void {
            try util.sleepMs(io, 1);
            util.increment(n);
        }
    };
    var n: u32 = 0;
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..5000) |_| try group.concurrent(io, S.f, .{&n});
    try group.await(io);
    try expectEqual(5000, n);
}

fn setFlag(flag: *bool) void {
    flag.* = true;
}

test "without room for tasks" {
    try util.withRuntime(.{ .max_tasks = 1 }, struct {
        fn f(rt: *zio.Runtime) !void {
            const rio = rt.io();
            var release: Io.Event = .unset;
            var occupant = try rio.concurrent(Io.Event.wait, .{ &release, rio });
            defer occupant.cancel(rio) catch {};

            // Reported, and not run.
            var ran = false;
            try expectError(error.ConcurrencyUnavailable, rio.concurrent(setFlag, .{&ran}));
            var group: Io.Group = .init;
            try expectError(error.ConcurrencyUnavailable, group.concurrent(rio, setFlag, .{&ran}));
            try expect(!ran);

            // Run before `async` returns.
            var future = rio.async(setFlag, .{&ran});
            try expect(ran);
            future.await(rio);
            ran = false;
            group.async(rio, setFlag, .{&ran});
            try expect(ran);
            try group.await(rio);

            release.set(rio);
            try occupant.await(rio);
            var again = try rio.concurrent(setFlag, .{&ran});
            again.await(rio);
        }
    }.f);
}

test "arguments that do not fit a stack" {
    try util.withRuntime(.{ .stack_size = 64 * 1024 }, struct {
        fn f(rt: *zio.Runtime) !void {
            const rio = rt.io();
            const S = struct {
                fn sum(a: [40_000]u8) u32 {
                    var n: u32 = 0;
                    for (a) |x| n += x;
                    return n;
                }
            };
            const a: [40_000]u8 = @splat(1);
            try expectError(error.ConcurrencyUnavailable, rio.concurrent(S.sum, .{a}));
            var future = rio.async(S.sum, .{a});
            try expectEqual(40_000, future.await(rio));
        }
    }.f);
}

test "a task run inline has its own cancel state" {
    try util.withRuntime(.{ .max_tasks = 1 }, struct {
        fn f(rt: *zio.Runtime) !void {
            const rio = rt.io();
            const S = struct {
                fn swallow(i: Io, canceled: *bool) void {
                    _ = i.swapCancelProtection(.unblocked);
                    i.checkCancel() catch {
                        canceled.* = true;
                    };
                    // Must not leak to the caller.
                    _ = i.swapCancelProtection(.blocked);
                }
                fn outer(i: Io, ready: *Io.Event, inner_canceled: *bool) !void {
                    ready.set(i);
                    var never: Io.Event = .unset;
                    try expectError(error.Canceled, never.wait(i));
                    i.recancel();
                    var future = i.async(swallow, .{ i, inner_canceled });
                    future.await(i);
                    // The request was for this task, whatever the inner did.
                    try expectError(error.Canceled, i.checkCancel());
                    try expectEqual(.unblocked, i.swapCancelProtection(.unblocked));
                }
            };
            var ready: Io.Event = .unset;
            var inner_canceled = false;
            var future = try rio.concurrent(S.outer, .{ rio, &ready, &inner_canceled });
            try ready.wait(rio);
            try future.cancel(rio);
            try expect(inner_canceled);
        }
    }.f);
}

test "canceling a group with a member that runs inline" {
    try util.withRuntime(.{ .max_tasks = 3 }, struct {
        const S = struct {
            fn member(i: Io, started: *Io.Event, canceled: *u32) void {
                started.set(i);
                i.sleep(.fromSeconds(3600), .awake) catch {
                    util.increment(canceled);
                };
            }
            fn adder(i: Io, group: *Io.Group, started: *Io.Event, canceled: *u32) !void {
                // No room for a task, so this returns when the member ends.
                group.async(i, member, .{ i, started, canceled });
                // The request was for the member only.
                try i.checkCancel();
            }
            fn canceler(i: Io, group: *Io.Group) void {
                group.cancel(i);
            }
        };
        fn f(rt: *zio.Runtime) !void {
            const rio = rt.io();
            var canceled: u32 = 0;
            var group: Io.Group = .init;
            var first: Io.Event = .unset;
            try group.concurrent(rio, S.member, .{ rio, &first, &canceled });
            try first.wait(rio);
            var release: Io.Event = .unset;
            var occupant = try rio.concurrent(Io.Event.wait, .{ &release, rio });
            defer occupant.cancel(rio) catch {};
            var second: Io.Event = .unset;
            var adder = try rio.concurrent(S.adder, .{ rio, &group, &second, &canceled });
            try second.wait(rio);
            group.cancel(rio);
            try expectEqual(2, canceled);
            try adder.await(rio);
        }
    }.f);
}

test "canceling a task while it runs another inline" {
    try util.withRuntime(.{ .max_tasks = 1 }, struct {
        const S = struct {
            fn inner(i: Io, started: *Io.Event, release: *Io.Event, canceled: *bool) void {
                started.set(i);
                release.waitTimeout(i, .{ .duration = .{ .raw = .fromMilliseconds(20), .clock = .awake } }) catch |err| {
                    canceled.* = err == error.Canceled;
                };
            }
            fn outer(i: Io, protection: Io.CancelProtection, started: *Io.Event, canceled: *bool) !void {
                const old = i.swapCancelProtection(protection);
                var release: Io.Event = .unset;
                var future = i.async(inner, .{ i, started, &release, canceled });
                future.await(i);
                if (protection == .blocked) try i.checkCancel();
                _ = i.swapCancelProtection(old);
                try expectError(error.Canceled, i.checkCancel());
            }
        };
        fn f(rt: *zio.Runtime) !void {
            const rio = rt.io();
            for ([_]Io.CancelProtection{ .unblocked, .blocked }) |protection| {
                var started: Io.Event = .unset;
                var canceled = false;
                var future = try rio.concurrent(S.outer, .{ rio, protection, &started, &canceled });
                try started.wait(rio);
                try future.cancel(rio);
                // Protection covers what a protected task runs inline.
                try expectEqual(protection == .unblocked, canceled);
            }
        }
    }.f);
}

test "any size of the queue" {
    for (
        [_]u16{ 0, 1, 2, 3, 5, 255, 257, 32768, 65535 },
        [_]usize{ 2, 2, 2, 4, 8, 256, 512, 32768, 32768 },
    ) |n, expected| {
        const S = struct {
            var actual: usize = 0;
        };
        // The kernel limits the memory that all rings of a user take, and
        // other tests run at the same time.
        for (0..500) |_| {
            util.withRuntime(.{ .ring_entries = n }, struct {
                fn f(rt: *zio.Runtime) !void {
                    try rt.io().sleep(.zero, .awake);
                    S.actual = rt.scheduler.ring.uring.sq.sqes.len;
                }
            }.f) catch |err| switch (err) {
                error.SystemResources => {
                    try util.sleepMs(io, 10);
                    continue;
                },
                else => |e| return e,
            };
            break;
        }
        try expectEqual(expected, S.actual);
    }
}

test "ready tasks do not starve timers" {
    const S = struct {
        fn play(mine: *Io.Semaphore, theirs: *Io.Semaphore) Io.Cancelable!void {
            while (true) {
                try mine.wait(io);
                theirs.post(io);
            }
        }
        /// Never waits for the ring.
        fn spin(turn: *std.atomic.Value(bool)) void {
            while (!turn.load(.monotonic)) {
                var future = io.async(nothing, .{});
                future.await(io);
            }
        }
        fn nothing() void {}
    };
    var a: Io.Semaphore = .{ .permits = 1 };
    var b: Io.Semaphore = .{};
    var one = try io.concurrent(S.play, .{ &a, &b });
    defer one.cancel(io) catch {};
    var two = try io.concurrent(S.play, .{ &b, &a });
    defer two.cancel(io) catch {};
    var stop: std.atomic.Value(bool) = .init(false);
    var three = try io.concurrent(S.spin, .{&stop});
    const start = Io.Timestamp.now(io, .awake);
    try util.sleepMs(io, 20);
    stop.store(true, .monotonic);
    three.await(io);
    try expect(util.elapsedMs(io, start) < 1000);
}

test "init and deinit again and again" {
    for (0..200) |_| {
        var rt: zio.Runtime = undefined;
        const S = struct {
            fn run(r: *zio.Runtime, ok: *bool) void {
                r.init(testing.allocator, .{ .ring_entries = 4 }) catch return;
                defer r.deinit();
                var future = r.io().concurrent(setFlag, .{ok}) catch return;
                future.await(r.io());
            }
        };
        var ok = false;
        const thread = try std.Thread.spawn(.{}, S.run, .{ &rt, &ok });
        thread.join();
        try expect(ok);
    }
}

// Cancellation

test "a cancel request is delivered once" {
    const S = struct {
        fn f(started: *Io.Event) !void {
            started.set(io);
            try expectError(error.Canceled, util.sleepMs(io, 60_000));
            // Delivered, so everything works again.
            try io.checkCancel();
            try util.sleepMs(io, 1);
            io.recancel();
            const outer = io.swapCancelProtection(.blocked);
            try expectEqual(.unblocked, outer);
            try util.sleepMs(io, 1);
            const inner = io.swapCancelProtection(.blocked);
            try expectEqual(.blocked, inner);
            _ = io.swapCancelProtection(inner);
            try util.sleepMs(io, 1);
            _ = io.swapCancelProtection(outer);
            try expectError(error.Canceled, util.sleepMs(io, 60_000));
            try util.sleepMs(io, 1);
        }
    };
    var started: Io.Event = .unset;
    var future = try io.concurrent(S.f, .{&started});
    try started.wait(io);
    try future.cancel(io);
}

test "a protected wait is not interrupted" {
    const S = struct {
        fn f(started: *Io.Event, event: *Io.Event) !void {
            const old = io.swapCancelProtection(.blocked);
            started.set(io);
            try event.wait(io);
            try util.sleepMs(io, 5);
            _ = io.swapCancelProtection(old);
            try expectError(error.Canceled, io.checkCancel());
        }
        fn setLater(event: *Io.Event) !void {
            try util.sleepMs(io, 10);
            event.set(io);
        }
    };
    var started: Io.Event = .unset;
    var event: Io.Event = .unset;
    var setter = try io.concurrent(S.setLater, .{&event});
    var future = try io.concurrent(S.f, .{ &started, &event });
    try started.wait(io);
    try future.cancel(io);
    try expect(event.isSet());
    try setter.await(io);
}

test "canceling a group whose members add members" {
    const S = struct {
        const Counts = struct { started: u32 = 0, canceled: u32 = 0, finished: u32 = 0 };
        fn member(group: *Io.Group, counts: *Counts, depth: u32) void {
            util.increment(&counts.started);
            const old = io.swapCancelProtection(.blocked);
            util.sleepMs(io, 1) catch unreachable;
            if (depth != 0) for (0..2) |_| {
                group.concurrent(io, member, .{ group, counts, depth - 1 }) catch unreachable;
            };
            _ = io.swapCancelProtection(old);
            util.sleepMs(io, 60_000) catch {
                util.increment(&counts.canceled);
            };
            util.increment(&counts.finished);
        }
    };
    var counts: S.Counts = .{};
    var group: Io.Group = .init;
    try group.concurrent(io, S.member, .{ &group, &counts, 6 });
    util.yield(io);
    group.cancel(io);
    try expectEqual(127, counts.started);
    try expectEqual(127, counts.canceled);
    try expectEqual(127, counts.finished);
    // The group can be used again, and is not canceled anymore.
    var ran = false;
    group.async(io, setFlag, .{&ran});
    try group.await(io);
    try expect(ran);
}

test "canceling a task that waits for a group" {
    const S = struct {
        fn member(canceled: *u32) void {
            util.sleepMs(io, 60_000) catch {
                util.increment(canceled);
            };
        }
        fn f(started: *Io.Event, canceled: *u32) !void {
            var group: Io.Group = .init;
            for (0..10) |_| try group.concurrent(io, member, .{canceled});
            started.set(io);
            try expectError(error.Canceled, group.await(io));
            try expectEqual(10, canceled.*);
        }
    };
    var started: Io.Event = .unset;
    var canceled: u32 = 0;
    var future = try io.concurrent(S.f, .{ &started, &canceled });
    try started.wait(io);
    try future.cancel(io);
}

// Parking

test "futex wait with another value" {
    var word: u32 = 1;
    io.futexWaitUncancelable(u32, &word, 0);
    try io.futexWait(u32, &word, 0);
    try io.futexWaitTimeout(u32, &word, 0, util.ms(60_000));
}

test "futex deadlines on every clock" {
    var word: u32 = 0;
    for ([_]Io.Clock{ .awake, .boot, .real }) |clock| {
        const start = Io.Timestamp.now(io, clock);
        // Passed already
        for ([_]i96{ std.math.minInt(i64), -1, 0, 1 }) |ns| {
            try io.futexWaitTimeout(u32, &word, 0, .{ .deadline = .{
                .raw = .fromNanoseconds(ns),
                .clock = clock,
            } });
        }
        try io.futexWaitTimeout(u32, &word, 0, .{ .duration = .{ .raw = .fromSeconds(-1), .clock = clock } });
        try expect(start.untilNow(io, clock).toMilliseconds() < 1000);
        // Ahead
        try io.futexWaitTimeout(u32, &word, 0, .{ .duration = .{ .raw = .fromMilliseconds(20), .clock = clock } });
        try expect(start.untilNow(io, clock).toMilliseconds() >= 20);
        const second = Io.Timestamp.now(io, clock);
        try io.futexWaitTimeout(u32, &word, 0, .{ .deadline = .{
            .raw = second.addDuration(.fromMilliseconds(20)),
            .clock = clock,
        } });
        try expect(second.untilNow(io, clock).toMilliseconds() >= 20);
    }
}

test "sleep on a CPU clock" {
    const S = struct {
        fn burn(stop: *std.atomic.Value(bool)) void {
            while (!stop.load(.monotonic)) std.atomic.spinLoopHint();
        }
    };
    var stop: std.atomic.Value(bool) = .init(false);
    const thread = try std.Thread.spawn(.{}, S.burn, .{&stop});
    const start = Io.Timestamp.now(io, .cpu_process);
    try io.sleep(.fromMilliseconds(20), .cpu_process);
    try expect(start.untilNow(io, .cpu_process).toMilliseconds() >= 20);
    stop.store(true, .monotonic);
    thread.join();
}

test "futex wake counts" {
    const S = struct {
        fn wait(word: *u32, woken: *u32) Io.Cancelable!void {
            try io.futexWait(u32, word, 0);
            util.increment(woken);
        }
    };
    var word: u32 = 0;
    var woken: u32 = 0;
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..10) |_| try group.concurrent(io, S.wait, .{ &word, &woken });
    try util.sleepMs(io, 5);
    for ([_]u32{ 0, 1, 3, std.math.maxInt(u32) }, [_]u32{ 0, 1, 4, 10 }) |n, total| {
        io.futexWake(u32, &word, n);
        try util.sleepMs(io, 5);
        try expectEqual(total, woken);
    }
    try group.await(io);
}

fn returnAtOnce() void {}

test "waking tasks without a system call" {
    // It is only so within a thread.
    if (backend.workers != 1) return error.SkipZigTest;
    const S = struct {
        fn wait(word: *u32) void {
            io.futexWaitUncancelable(u32, word, 0);
        }
    };
    const stats = &backend.runtime.scheduler.ring.stats;
    var word: u32 = 0;
    // The first wait starts to listen for other threads.
    var future = try io.concurrent(S.wait, .{&word});
    try util.sleepMs(io, 1);
    io.futexWake(u32, &word, 1);
    future.await(io);
    const before = stats.submitted_ops;
    for (0..100) |_| {
        future = try io.concurrent(S.wait, .{&word});
        // Lets the task run up to its wait.
        var other = try io.concurrent(returnAtOnce, .{});
        other.await(io);
        io.futexWake(u32, &word, 1);
        future.await(io);
    }
    try expectEqual(before, stats.submitted_ops);
}

test "a wake is not lost to a canceled task" {
    const S = struct {
        fn wait(word: *u32, woken: *u32) Io.Cancelable!void {
            try io.futexWait(u32, word, 0);
            util.increment(woken);
        }
    };
    var word: u32 = 0;
    // Canceled first: the wake goes to the other one.
    {
        var woken = [_]u32{ 0, 0 };
        var a = try io.concurrent(S.wait, .{ &word, &woken[0] });
        var b = try io.concurrent(S.wait, .{ &word, &woken[1] });
        try util.sleepMs(io, 1);
        try expectError(error.Canceled, a.cancel(io));
        io.futexWake(u32, &word, 1);
        try b.await(io);
        try expectEqual([_]u32{ 0, 1 }, woken);
    }
    // Woken first: the task reports that instead.
    {
        var woken: u32 = 0;
        var a = try io.concurrent(S.wait, .{ &word, &woken });
        try util.sleepMs(io, 1);
        io.futexWake(u32, &word, 1);
        try a.cancel(io);
        try expectEqual(1, woken);
    }
}

test "tasks with and without a timeout and threads wait together" {
    const S = struct {
        fn task(word: *u32, woken: *std.atomic.Value(u32), timeout: Io.Timeout) void {
            io.futexWaitTimeout(u32, word, 0, timeout) catch return;
            _ = woken.fetchAdd(1, .monotonic);
        }
        fn thread(word: *u32, woken: *std.atomic.Value(u32)) void {
            io.futexWaitUncancelable(u32, word, 0);
            _ = woken.fetchAdd(1, .monotonic);
        }
        fn wake(word: *u32, n: u32) void {
            io.futexWake(u32, word, n);
        }
    };
    for ([_]bool{ false, true }) |from_thread| {
        var word: u32 = 0;
        var woken: std.atomic.Value(u32) = .init(0);
        var group: Io.Group = .init;
        defer group.cancel(io);
        for (0..4) |_| try group.concurrent(io, S.task, .{ &word, &woken, .none });
        for (0..4) |_| try group.concurrent(io, S.task, .{ &word, &woken, util.ms(60_000) });
        var threads: [4]std.Thread = undefined;
        for (&threads) |*t| t.* = try std.Thread.spawn(.{}, S.thread, .{ &word, &woken });
        try util.sleepMs(io, 50);
        // Each wakes exactly as many as it says.
        for ([_]u32{ 1, 2, 3, 1, 100 }, [_]u32{ 1, 3, 6, 7, 12 }) |n, total| {
            if (from_thread) {
                const waker = try std.Thread.spawn(.{}, S.wake, .{ &word, n });
                waker.join();
            } else S.wake(&word, n);
            const start = Io.Timestamp.now(io, .awake);
            while (woken.load(.monotonic) < total and util.elapsedMs(io, start) < 10_000) try util.sleepMs(io, 1);
            try util.sleepMs(io, 5);
            try expectEqual(total, woken.load(.monotonic));
        }
        try group.await(io);
        for (threads) |t| t.join();
    }
}

test "listening for other threads after a completion was reaped early" {
    const S = struct {
        fn wait(word: *u32) void {
            io.futexWaitUncancelable(u32, word, 0);
        }
        fn wakeLater(word: *u32) void {
            _ = linux.nanosleep(&.{ .sec = 0, .nsec = 50 * std.time.ns_per_ms }, null);
            // The other thread may not even be waiting yet.
            @atomicStore(u32, word, 1, .release);
            io.futexWake(u32, word, 1);
        }
    };
    const scheduler = &backend.runtime.scheduler;
    // Someone has to be waiting for the runtime to listen.
    var other: u32 = 0;
    var future = try io.concurrent(S.wait, .{&other});
    try util.sleepMs(io, 1);
    // As if a thread were late to announce waiters that were found already
    _ = scheduler.mailbox.signal.fetchAdd(1, .release);
    _ = linux.futex_3arg(&scheduler.mailbox.signal.raw, .{ .cmd = .WAKE, .private = true }, 1);
    // The next look at the ring happens although nothing is ready.
    scheduler.switches = std.math.maxInt(u32);
    var word: u32 = 0;
    const thread = try std.Thread.spawn(.{}, S.wakeLater, .{&word});
    io.futexWaitUncancelable(u32, &word, 0);
    thread.join();
    io.futexWake(u32, &other, 1);
    future.await(io);
}

test "a wake is for one address only" {
    // Relies on the order in which tasks run.
    if (backend.workers != 1) return error.SkipZigTest;
    // Far more than there are buckets in the table
    const n = 2000;
    const S = struct {
        var words: [n]u32 = @splat(0);
        var woken: [n]bool = @splat(false);
        fn wait(i: usize) void {
            io.futexWaitUncancelable(u32, &words[i], 0);
            woken[i] = true;
        }
    };
    var group: Io.Group = .init;
    for (0..n) |i| try group.concurrent(io, S.wait, .{i});
    try util.sleepMs(io, 1);
    // The last ones first, so that others come before them in their buckets
    for (0..n) |i| {
        io.futexWake(u32, &S.words[n - 1 - i], 1);
        if (i % 100 == 0) try util.sleepMs(io, 0);
        if (i % 100 == 0) try expectEqual(i + 1, std.mem.countScalar(bool, &S.woken, true));
        if (i % 100 == 0) try expect(S.woken[n - 1 - i]);
    }
    try group.await(io);
}

test "tasks do not starve a waiting thread" {
    const S = struct {
        fn thread(word: *u32, woken: *std.atomic.Value(bool)) void {
            io.futexWaitUncancelable(u32, word, 0);
            woken.store(true, .release);
        }
        fn task(word: *u32, stop: *bool) void {
            while (!stop.*) io.futexWaitUncancelable(u32, word, 0);
        }
    };
    var word: u32 = 0;
    var woken: std.atomic.Value(bool) = .init(false);
    var stop = false;
    var group: Io.Group = .init;
    for (0..4) |_| try group.concurrent(io, S.task, .{ &word, &stop });
    const thread = try std.Thread.spawn(.{}, S.thread, .{ &word, &woken });
    try util.sleepMs(io, 20);
    // One at a time, while there is always a task to wake.
    for (0..1000) |_| {
        if (woken.load(.acquire)) break;
        io.futexWake(u32, &word, 1);
        try util.sleepMs(io, 1);
    }
    const in_time = woken.load(.acquire);
    stop = true;
    word = 1;
    io.futexWake(u32, &word, std.math.maxInt(u32));
    thread.join();
    try group.await(io);
    try expect(in_time);
}

test "threads wake tasks that are being canceled" {
    const rounds = 3000;
    const S = struct {
        fn wake(word: *std.atomic.Value(u32), stop: *std.atomic.Value(bool)) void {
            while (!stop.load(.monotonic)) io.futexWake(u32, &word.raw, 1);
        }
        fn wait(word: *std.atomic.Value(u32)) Io.Cancelable!void {
            try io.futexWait(u32, &word.raw, 0);
        }
    };
    var word: std.atomic.Value(u32) = .init(0);
    var stop: std.atomic.Value(bool) = .init(false);
    var threads: [3]std.Thread = undefined;
    for (&threads) |*t| t.* = try std.Thread.spawn(.{}, S.wake, .{ &word, &stop });
    defer {
        stop.store(true, .monotonic);
        for (threads) |t| t.join();
    }
    for (0..rounds) |i| {
        var futures: [4]Io.Future(Io.Cancelable!void) = undefined;
        for (&futures) |*f| f.* = try io.concurrent(S.wait, .{&word});
        if (i % 2 == 0) try util.sleepMs(io, 0);
        for (&futures) |*f| f.cancel(io) catch |err| try expectEqual(error.Canceled, err);
    }
}

// Other threads

test "futex between a task and a thread" {
    const rounds = 5000;
    const S = struct {
        fn play(turn: *std.atomic.Value(u32), me: u32) void {
            for (0..rounds) |_| {
                while (turn.load(.acquire) != me) io.futexWaitUncancelable(u32, &turn.raw, 1 - me);
                turn.store(1 - me, .release);
                io.futexWake(u32, &turn.raw, 1);
            }
        }
    };
    var turn: std.atomic.Value(u32) = .init(0);
    const thread = try std.Thread.spawn(.{}, S.play, .{ &turn, 1 });
    S.play(&turn, 0);
    thread.join();
}

test "events between tasks and threads" {
    const S = struct {
        fn answer(question: *Io.Event, reply: *Io.Event) void {
            question.waitUncancelable(io);
            reply.set(io);
        }
    };
    for (0..1000) |i| {
        var question: Io.Event = .unset;
        var reply: Io.Event = .unset;
        const thread = try std.Thread.spawn(.{}, S.answer, .{ &question, &reply });
        if (i % 2 == 0) util.yield(io);
        question.set(io);
        try reply.wait(io);
        thread.join();
    }
}

test "a queue between tasks and threads" {
    const n = 20_000;
    const S = struct {
        fn produce(queue: *Io.Queue(u32), done: *Io.Event) void {
            for (0..n) |i| queue.putOneUncancelable(io, @intCast(i)) catch unreachable;
            done.set(io);
        }
        fn consume(queue: *Io.Queue(u32), sum: *std.atomic.Value(u64)) void {
            while (queue.getOneUncancelable(io)) |x| {
                _ = sum.fetchAdd(x, .monotonic);
            } else |_| {}
        }
    };
    var buffer: [16]u32 = undefined;
    var queue: Io.Queue(u32) = .init(&buffer);
    var sum: std.atomic.Value(u64) = .init(0);
    const consumer = try std.Thread.spawn(.{}, S.consume, .{ &queue, &sum });
    var consumer_task = try io.concurrent(S.consume, .{ &queue, &sum });
    var produced: Io.Event = .unset;
    const producer = try std.Thread.spawn(.{}, S.produce, .{ &queue, &produced });
    var ignored: Io.Event = .unset;
    var producer_task = try io.concurrent(S.produce, .{ &queue, &ignored });
    producer_task.await(io);
    // The thread may need the consumer task, so blocking in `join` is not an
    // option before it is done.
    try produced.wait(io);
    producer.join();
    queue.close(io);
    consumer_task.await(io);
    consumer.join();
    try expectEqual(n * (n - 1), sum.load(.monotonic));
}

test "blocking calls and tasks on other threads" {
    const S = struct {
        fn run(result: *anyerror!void) void {
            result.* = body();
        }
        fn body() !void {
            var ran = false;
            try expectError(error.ConcurrencyUnavailable, io.concurrent(setFlag, .{&ran}));
            var future = io.async(setFlag, .{&ran});
            try expect(ran);
            future.await(io);
            var group: Io.Group = .init;
            try expectError(error.ConcurrencyUnavailable, group.concurrent(io, setFlag, .{&ran}));
            ran = false;
            group.async(io, setFlag, .{&ran});
            try expect(ran);
            try group.await(io);
            try util.sleepMs(io, 1);
            try io.checkCancel();
            const pipe: util.Pair = try .pipe();
            defer pipe.close();
            pipe.write("hello");
            var buffer: [10]u8 = undefined;
            var data = [_][]u8{&buffer};
            try expectEqual(5, try pipe.file(0).readStreaming(io, &data));
            try expectError(error.Timeout, io.operateTimeout(.{ .file_read_streaming = .{
                .file = pipe.file(0),
                .data = &data,
            } }, util.ms(5)));
        }
    };
    var result: anyerror!void = undefined;
    const thread = try std.Thread.spawn(.{}, S.run, .{&result});
    thread.join();
    try result;
}

// After `ThreadsAndFibersDontDeadlock` of folly/fibers
test "tasks and a thread share a lock" {
    const S = struct {
        fn thread(mutex: *Io.Mutex, count: *u32) void {
            for (0..100) |_| {
                mutex.lockUncancelable(io);
                count.* += 1;
                mutex.unlock(io);
                io.sleep(.fromMicroseconds(100), .awake) catch unreachable;
            }
        }
        fn task(mutex: *Io.Mutex, count: *u32) void {
            for (0..20) |_| {
                mutex.lockUncancelable(io);
                count.* += 1;
                io.sleep(.fromMicroseconds(20), .awake) catch unreachable;
                mutex.unlock(io);
                io.sleep(.fromMicroseconds(100), .awake) catch unreachable;
            }
        }
    };
    var mutex: Io.Mutex = .init;
    var count: u32 = 0;
    const thread = try std.Thread.spawn(.{}, S.thread, .{ &mutex, &count });
    var group: Io.Group = .init;
    for (0..100) |_| try group.concurrent(io, S.task, .{ &mutex, &count });
    try group.await(io);
    thread.join();
    try expectEqual(100 + 100 * 20, count);
}
