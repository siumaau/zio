//! Several workers. With `-Dplacement=scattered`, the default, every task starts on
//! another worker than the one that starts it, unless a test says otherwise.
const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectError = testing.expectError;
const linux = std.os.linux;
const zio = @import("zio");
const backend = @import("backend");
const util = @import("util.zig");

const Runtime = zio.Runtime;
const options: Runtime.Options = .{ .workers = 4, .placement = backend.placement };

fn load(ptr: *const u32) u32 {
    return @atomicLoad(u32, ptr, .monotonic);
}

test "tasks run at the same time" {
    const S = struct {
        /// Returns only if all are running, since none gives way.
        fn meet(arrived: *u32) void {
            util.increment(arrived);
            while (load(arrived) != 4) std.atomic.spinLoopHint();
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var arrived: u32 = 0;
            var futures: [3]Io.Future(void) = undefined;
            for (&futures) |*future| future.* = try io.concurrent(meet, .{&arrived});
            meet(&arrived);
            for (&futures) |*future| future.await(io);
        }
    };
    try util.withRuntime(.{ .workers = 4 }, S.f);
}

test "small tasks that compute spread over idle workers" {
    const S = struct {
        fn work(io: Io, threads: *[4]std.atomic.Value(i32)) void {
            const tid = linux.gettid();
            for (threads) |*t| {
                if (t.load(.monotonic) == tid) break;
                if (t.cmpxchgStrong(0, tid, .monotonic, .monotonic) == null) break;
            }
            const start = Io.Timestamp.now(io, .awake);
            while (util.elapsedMs(io, start) < 20) std.atomic.spinLoopHint();
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            try util.sleepMs(io, 20); // until the others are asleep
            var threads: [4]std.atomic.Value(i32) = @splat(.init(0));
            var group: Io.Group = .init;
            for (0..8) |_| try group.concurrent(io, work, .{ io, &threads });
            try group.await(io);
            try expect(threads[1].load(.monotonic) != 0);
        }
    };
    try util.withRuntime(.{ .workers = 4 }, S.f);
}

test "canceling a task that only computes" {
    const S = struct {
        fn spin(io: Io, started: *u32) Io.Cancelable!void {
            util.increment(started);
            while (true) try io.checkCancel();
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..200) |_| {
                var started: u32 = 0;
                var future = try io.concurrent(spin, .{ io, &started });
                try expectError(error.Canceled, future.cancel(io));
                var group: Io.Group = .init;
                for (0..3) |_| try group.concurrent(io, spin, .{ io, &started });
                group.cancel(io);
                try expectEqual(4, load(&started));
            }
        }
    };
    try util.withRuntime(options, S.f);
}

test "ending, awaiting and canceling at the same moment" {
    const S = struct {
        fn task(io: Io, spins: u32) Io.Cancelable!u32 {
            for (0..spins) |_| std.atomic.spinLoopHint();
            if (spins % 3 == 0) try io.sleep(.fromMicroseconds(spins % 7), .awake);
            return spins;
        }
        fn driver(io: Io, seed: u64) !void {
            var prng: std.Random.DefaultPrng = .init(seed);
            const random = prng.random();
            for (0..3000) |_| {
                const spins = random.uintLessThan(u32, 300);
                var future = try io.concurrent(task, .{ io, spins });
                for (0..random.uintLessThan(u32, 300)) |_| std.atomic.spinLoopHint();
                if (random.boolean()) {
                    try expectEqual(spins, try future.await(io));
                } else if (future.cancel(io)) |result| {
                    try expectEqual(spins, result);
                } else |err| try expectEqual(error.Canceled, err);
            }
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var drivers: [6]Io.Future(anyerror!void) = undefined;
            for (&drivers, 0..) |*d, i| d.* = try io.concurrent(driverAny, .{ io, i });
            var result: anyerror!void = {};
            for (&drivers) |*d| d.await(io) catch |err| {
                result = err;
            };
            try result;
        }
        fn driverAny(io: Io, seed: u64) anyerror!void {
            return driver(io, seed);
        }
    };
    try util.withRuntime(options, S.f);
}

test "groups under pressure" {
    const S = struct {
        const Counts = struct { started: u32 = 0, ended: u32 = 0 };
        fn member(io: Io, group: *Io.Group, counts: *Counts, depth: u32) void {
            util.increment(&counts.started);
            defer util.increment(&counts.ended);
            if (depth != 0) for (0..2) |_| group.async(io, member, .{ io, group, counts, depth - 1 });
            if (depth % 2 == 0) io.sleep(.fromMicroseconds(3), .awake) catch {};
        }
        fn nested(io: Io, counts: *Counts) void {
            // A request passes through this one to the inner group.
            var inner: Io.Group = .init;
            for (0..3) |_| inner.async(io, member, .{ io, &inner, counts, 1 });
            inner.await(io) catch {};
        }
        fn driver(io: Io, seed: u64) void {
            var prng: std.Random.DefaultPrng = .init(seed);
            const random = prng.random();
            for (0..400) |_| {
                var counts: Counts = .{};
                // Always at the same address
                var group: Io.Group = .init;
                for (0..2) |_| {
                    group.async(io, member, .{ io, &group, &counts, 2 });
                    group.async(io, nested, .{ io, &counts });
                    for (0..random.uintLessThan(u32, 500)) |_| std.atomic.spinLoopHint();
                    if (random.boolean()) group.cancel(io) else group.await(io) catch unreachable;
                    std.debug.assert(load(&counts.started) == load(&counts.ended));
                    // The group is as good as new: not canceled.
                    var fresh: Io.Cancelable!void = error.Canceled;
                    group.async(io, check, .{ io, &fresh });
                    group.await(io) catch unreachable;
                    fresh catch @panic("a request outlived the tasks of the group");
                }
                std.debug.assert(load(&counts.started) == 2 * (7 + 9));
                group = undefined;
            }
        }
        fn check(io: Io, result: *Io.Cancelable!void) void {
            result.* = io.checkCancel();
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var drivers: [6]Io.Future(void) = undefined;
            for (&drivers, 0..) |*d, i| d.* = try io.concurrent(driver, .{ io, i });
            for (&drivers) |*d| d.await(io);
        }
    };
    try util.withRuntime(options, S.f);
}

test "a group ends while the task that waits for it is canceled" {
    const S = struct {
        fn member(spins: u32) void {
            for (0..spins) |_| std.atomic.spinLoopHint();
        }
        fn check(io: Io, result: *Io.Cancelable!void) void {
            result.* = io.checkCancel();
        }
        fn waiter(io: Io, spins: u32, waiting: *u32) Io.Cancelable!void {
            var group: Io.Group = .init;
            group.async(io, member, .{spins});
            util.increment(waiting);
            const outcome = group.await(io);
            var fresh: Io.Cancelable!void = error.Canceled;
            const old = io.swapCancelProtection(.blocked);
            defer _ = io.swapCancelProtection(old);
            group.async(io, check, .{ io, &fresh });
            group.await(io) catch unreachable;
            fresh catch @panic("the group was still canceled");
            return outcome;
        }
        fn driver(io: Io, seed: u64) void {
            var prng: std.Random.DefaultPrng = .init(seed);
            const random = prng.random();
            for (0..3000) |_| {
                var waiting: u32 = 0;
                var future = io.concurrent(waiter, .{ io, random.uintLessThan(u32, 400), &waiting }) catch unreachable;
                while (load(&waiting) == 0) std.atomic.spinLoopHint();
                for (0..random.uintLessThan(u32, 400)) |_| std.atomic.spinLoopHint();
                future.cancel(io) catch {};
            }
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            // Leaves a worker for the others, since this one waits by spinning.
            var future = try io.concurrent(driver, .{ io, 1 });
            future.await(io);
        }
    };
    try util.withRuntime(.{ .workers = 6, .placement = backend.placement }, S.f);
}

test "locks, conditions and queues between workers" {
    const S = struct {
        const Shared = struct {
            mutex: Io.Mutex = .init,
            /// Protected by the lock, so an ordinary variable.
            count: u64 = 0,
            sum: std.atomic.Value(u64) = .init(0),
            queue: Io.Queue(u32),
        };
        fn add(io: Io, shared: *Shared) void {
            for (0..5000) |_| {
                shared.mutex.lockUncancelable(io);
                defer shared.mutex.unlock(io);
                shared.count += 1;
            }
        }
        fn produce(io: Io, shared: *Shared) void {
            for (1..2001) |i| shared.queue.putOne(io, @intCast(i)) catch unreachable;
        }
        fn consume(io: Io, shared: *Shared) void {
            while (shared.queue.getOne(io)) |n| {
                _ = shared.sum.fetchAdd(n, .monotonic);
            } else |_| {}
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var buffer: [3]u32 = undefined;
            var shared: Shared = .{ .queue = .init(&buffer) };
            var group: Io.Group = .init;
            var consumers: Io.Group = .init;
            for (0..6) |_| {
                try group.concurrent(io, add, .{ io, &shared });
                try group.concurrent(io, produce, .{ io, &shared });
                try consumers.concurrent(io, consume, .{ io, &shared });
            }
            try group.await(io);
            shared.queue.close(io);
            try consumers.await(io);
            try expectEqual(6 * 5000, shared.count);
            try expectEqual(6 * 2000 * 2001 / 2, shared.sum.load(.monotonic));
        }
    };
    try util.withRuntime(options, S.f);
}

test "a thread wakes tasks on every worker" {
    const S = struct {
        fn wait(io: Io, word: *u32, woken: *u32) void {
            while (load(word) == 0) io.futexWaitUncancelable(u32, word, 0);
            util.increment(woken);
        }
        fn wake(io: Io, word: *u32) void {
            @atomicStore(u32, word, 1, .release);
            io.futexWake(u32, word, std.math.maxInt(u32));
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..100) |_| {
                var word: u32 = 0;
                var woken: u32 = 0;
                var group: Io.Group = .init;
                for (0..12) |_| try group.concurrent(io, wait, .{ io, &word, &woken });
                const thread = try std.Thread.spawn(.{}, wake, .{ io, &word });
                try group.await(io);
                thread.join();
                try expectEqual(12, woken);
            }
        }
    };
    try util.withRuntime(options, S.f);
}

test "a batch moves to another worker" {
    const S = struct {
        const Shared = struct { batch: *Io.Batch, pipes: *const [2]util.Pair };
        fn read(io: Io, shared: Shared) !void {
            const batch = shared.batch;
            // The one that has not finished yet goes on here.
            shared.pipes[1].write("b");
            if (batch.next() == null) try batch.awaitConcurrent(io, .none);
        }
        fn finish(io: Io, shared: Shared) void {
            shared.batch.cancel(io);
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..100) |i| {
                const pipes: [2]util.Pair = .{ try .pipe(), try .pipe() };
                defer for (pipes) |pipe| pipe.close();
                var buffers: [2][1]u8 = undefined;
                var storage: [2]Io.Operation.Storage = undefined;
                var batch: Io.Batch = .init(&storage);
                const vectors: [2][1][]u8 = .{ .{&buffers[0]}, .{&buffers[1]} };
                for (&pipes, &vectors) |pipe, *vector| _ = batch.add(.{ .file_read_streaming = .{
                    .file = pipe.file(0),
                    .data = vector,
                } });
                pipes[0].write("a");
                try batch.awaitConcurrent(io, .none);
                try expectEqual(0, batch.next().?.index);
                try expectEqual('a', buffers[0][0]);
                const shared: Shared = .{ .batch = &batch, .pipes = &pipes };
                if (i % 2 == 0) {
                    var future = try io.concurrent(read, .{ io, shared });
                    try future.await(io);
                    const completion = batch.next().?;
                    try expectEqual(1, completion.index);
                    try expectEqual(1, try completion.result.file_read_streaming);
                    try expectEqual('b', buffers[1][0]);
                    batch.cancel(io);
                } else {
                    var future = try io.concurrent(finish, .{ io, shared });
                    future.await(io);
                    // Nothing reads from it anymore.
                    pipes[1].write("c");
                    var buffer: [1]u8 = undefined;
                    try expectEqual(1, try pipes[1].file(0).readStreaming(io, &.{&buffer}));
                }
            }
        }
    };
    try util.withRuntime(options, S.f);
}

test "the time to take over a batch counts for its timeout" {
    const S = struct {
        fn read(io: Io, batch: *Io.Batch, started: *u32) !void {
            const start = Io.Timestamp.now(io, .awake);
            util.increment(started);
            const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(400), .clock = .awake } };
            try expectError(error.Timeout, batch.awaitConcurrent(io, timeout));
            const elapsed = util.elapsedMs(io, start);
            try expect(elapsed >= 400 and elapsed < 650);
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            const pipes: [2]util.Pair = .{ try .pipe(), try .pipe() };
            defer for (pipes) |pipe| pipe.close();
            var buffers: [2][1]u8 = undefined;
            var storage: [2]Io.Operation.Storage = undefined;
            var batch: Io.Batch = .init(&storage);
            const vectors: [2][1][]u8 = .{ .{&buffers[0]}, .{&buffers[1]} };
            for (&pipes, &vectors) |pipe, *vector| _ = batch.add(.{ .file_read_streaming = .{
                .file = pipe.file(0),
                .data = vector,
            } });
            pipes[0].write("a");
            try batch.awaitConcurrent(io, .none);
            try expectEqual(0, batch.next().?.index);
            var started: u32 = 0;
            var future = try io.concurrent(read, .{ io, &batch, &started });
            while (load(&started) == 0) std.atomic.spinLoopHint();
            // The other worker needs this one to get at the operations.
            const start = Io.Timestamp.now(io, .awake);
            while (util.elapsedMs(io, start) < 300) std.atomic.spinLoopHint();
            try future.await(io);
            batch.cancel(io);
        }
    };
    try util.withRuntime(options, S.f);
}

test "the limit on tasks holds for all workers together" {
    const S = struct {
        fn spawn(io: Io, start: *Io.Event, peak: *std.atomic.Value(u32), live: *std.atomic.Value(u32)) void {
            start.waitUncancelable(io);
            var group: Io.Group = .init;
            for (0..2000) |_| group.concurrent(io, member, .{ io, peak, live }) catch {};
            group.await(io) catch unreachable;
        }
        fn member(io: Io, peak: *std.atomic.Value(u32), live: *std.atomic.Value(u32)) void {
            _ = peak.fetchMax(live.fetchAdd(1, .monotonic) + 1, .monotonic);
            io.sleep(.fromMicroseconds(200), .awake) catch unreachable;
            _ = live.fetchSub(1, .monotonic);
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var peak: std.atomic.Value(u32) = .init(0);
            var live: std.atomic.Value(u32) = .init(0);
            var start: Io.Event = .unset;
            var spawners: [4]Io.Future(void) = undefined;
            for (&spawners) |*s| s.* = try io.concurrent(spawn, .{ io, &start, &peak, &live });
            // Not before all of them are there, since they count as well
            start.set(io);
            for (&spawners) |*s| s.await(io);
            // Fewer if attempts that fail count for a moment. Each of the four that
            // was awaited makes room for another one, except for the last.
            try expect(peak.load(.monotonic) <= 20 - 1);

            // All of the room can be used.
            var stop: Io.Event = .unset;
            var group: Io.Group = .init;
            var count: usize = 0;
            while (group.concurrent(io, Io.Event.waitUncancelable, .{ &stop, io })) |_| count += 1 else |_| {}
            try expectEqual(20, count);
            stop.set(io);
            try group.await(io);
            try expectEqual(0, rt.live.load(.monotonic));
            for (0..4) |i| try expectEqual(0, rt.schedulerAt(i).load.load(.monotonic));
        }
    };
    try util.withRuntime(.{ .workers = 4, .placement = backend.placement, .max_tasks = 20 }, S.f);
}

test "standard error is locked by one task of all" {
    const S = struct {
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var holders: u32 = 0;
            var count: u32 = 0;
            var group: Io.Group = .init;
            for (0..20) |_| try group.concurrent(io, hold, .{ io, &holders, &count });
            try group.await(io);
            try expectEqual(20, count);
        }
        fn hold(io: Io, holders: *u32, count: *u32) void {
            _ = io.lockStderr(&.{}, null) catch unreachable;
            defer io.unlockStderr();
            std.debug.assert(@atomicRmw(u32, holders, .Add, 1, .monotonic) == 0);
            io.sleep(.fromMicroseconds(100), .awake) catch unreachable;
            std.debug.assert(@atomicRmw(u32, holders, .Sub, 1, .monotonic) == 1);
            count.* += 1;
        }
    };
    try util.withRuntime(options, S.f);
}

test "a runtime starts completely or not at all" {
    const S = struct {
        fn f() !void {
            // Every worker needs a descriptor for its ring.
            const next = linux.dup(0);
            _ = linux.close(@intCast(next));
            var saved: linux.rlimit = undefined;
            _ = linux.getrlimit(.NOFILE, &saved);
            errdefer _ = linux.setrlimit(.NOFILE, &saved);
            for (0..6) |available| {
                const limit: linux.rlimit = .{ .cur = next + available, .max = saved.max };
                _ = linux.setrlimit(.NOFILE, &limit);
                var rt: Runtime = undefined;
                try expectError(error.ProcessFdQuotaExceeded, rt.init(testing.allocator, .{ .workers = 7 }));
            }
            _ = linux.setrlimit(.NOFILE, &saved);
            // Nothing was left open.
            const after = linux.dup(0);
            _ = linux.close(@intCast(after));
            try expectEqual(next, after);
            try util.withRuntime(.{ .workers = 7 }, nothing);
        }
        fn nothing(_: *Runtime) !void {}
        fn run(result: *anyerror!void) void {
            result.* = f();
        }
    };
    var result: anyerror!void = undefined;
    const thread = try std.Thread.spawn(.{}, S.run, .{&result});
    thread.join();
    try result;
}

test "runtimes come and go" {
    const S = struct {
        fn nothing(_: *Runtime) !void {}
        fn sleepThenEnd(rt: *Runtime) !void {
            try util.sleepMs(rt.io(), 2); // the workers are asleep now
        }
        var outer: *Runtime = undefined;
        fn useAnother(rt: *Runtime) !void {
            outer = rt;
            var event: Io.Event = .unset;
            var future = try rt.io().concurrent(Io.Event.waitUncancelable, .{ &event, rt.io() });
            try util.withRuntime(options, inner);
            event.set(rt.io());
            future.await(rt.io());
        }
        fn inner(rt: *Runtime) !void {
            var future = try rt.io().concurrent(foreign, .{});
            try future.await(rt.io());
        }
        /// To the outer runtime, the workers of the inner one are other threads.
        fn foreign() anyerror!void {
            const io = outer.io();
            try expectError(error.ConcurrencyUnavailable, io.concurrent(foreign, .{}));
            try util.sleepMs(io, 1);
            var mutex: Io.Mutex = .init;
            try mutex.lock(io);
            mutex.unlock(io);
        }
    };
    for (0..30) |_| {
        try util.withRuntime(options, S.nothing);
        try util.withRuntime(options, S.sleepThenEnd);
        try util.withRuntime(options, S.useAnother);
    }
}
