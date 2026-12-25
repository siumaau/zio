//! Tasks that have not started are run by whichever worker has time.
const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const zio = @import("zio");
const util = @import("util.zig");

const Runtime = zio.Runtime;

fn load(ptr: *const u32) u32 {
    return @atomicLoad(u32, ptr, .monotonic);
}

/// Without giving way to other tasks on the thread.
fn spin(count: usize) void {
    for (0..count) |_| std.atomic.spinLoopHint();
}

test "one other task runs while its creator computes" {
    const S = struct {
        fn work(done: *u32) void {
            util.increment(done);
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..200) |i| {
                // Sometimes the other worker is asleep, sometimes about to be.
                if (i % 20 == 0) try util.sleepMs(io, 2) else spin(i * 20);
                var done: u32 = 0;
                var future = io.async(work, .{&done});
                while (load(&done) == 0) std.atomic.spinLoopHint();
                future.await(io);
            }
        }
    };
    try util.withRuntime(.{ .workers = 2 }, S.f);
}

test "an idle worker does not hand tasks to a busy one" {
    const S = struct {
        fn wait(io: Io, done: *Io.Event) void {
            done.waitUncancelable(io);
        }
        fn quick(started: *u32) void {
            util.increment(started);
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var done: Io.Event = .unset;
            var group: Io.Group = .init;
            // The other worker takes these, and has more tasks from then on.
            for (0..8) |_| group.async(io, wait, .{ io, &done });
            while (rt.schedulerAt(1).load.load(.monotonic) < 8) std.atomic.spinLoopHint();
            for (0..200) |_| {
                var started: u32 = 0;
                var future = io.async(quick, .{&started});
                while (load(&started) == 0) std.atomic.spinLoopHint();
                future.await(io);
            }
            done.set(io);
            try group.await(io);
        }
    };
    try util.withRuntime(.{ .workers = 2 }, S.f);
}

test "all workers are summoned when there is enough to do" {
    const S = struct {
        const workers = 6;
        fn meet(arrived: *u32) void {
            util.increment(arrived);
            while (load(arrived) < workers) std.atomic.spinLoopHint();
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..50) |i| {
                if (i % 5 == 0) try util.sleepMs(io, 2);
                var arrived: u32 = 0;
                var group: Io.Group = .init;
                for (0..workers - 1) |_| group.async(io, meet, .{&arrived});
                meet(&arrived);
                try group.await(io);
            }
        }
    };
    try util.withRuntime(.{ .workers = S.workers }, S.f);
}

test "tasks that wait are spread" {
    const S = struct {
        fn wait(io: Io, done: *Io.Event) void {
            done.waitUncancelable(io);
        }
        /// Returns how many of 100 tasks one worker got at most.
        fn largestShare(rt: *Runtime) !usize {
            const io = rt.io();
            var done: Io.Event = .unset;
            var group: Io.Group = .init;
            // One by one, as when connections arrive. This worker has time for all of
            // them, but should not end up with them.
            for (0..100) |_| {
                try group.concurrent(io, wait, .{ io, &done });
                try io.sleep(.fromMicroseconds(100), .awake);
            }
            var most: usize = 0;
            var sum: usize = 0;
            for (0..4) |i| {
                const n = rt.schedulerAt(i).load.load(.monotonic);
                most = @max(most, n);
                sum += n;
            }
            done.set(io);
            try group.await(io);
            try expectEqual(100, sum);
            return most;
        }
        fn f(rt: *Runtime) !void {
            // If the computer is busy, a worker that gets no time leaves its share
            // to the others, so look at the average. It is about 45, and 65 to 85
            // if tasks are only taken and not sent.
            for (0..3) |_| {
                var sum: usize = 0;
                for (0..20) |_| sum += try largestShare(rt);
                if (sum / 20 < 60) return;
            }
            return error.Uneven;
        }
    };
    try util.withRuntime(.{ .workers = 4 }, S.f);
}

test "canceling tasks while they move" {
    const S = struct {
        const Shared = struct { started: u32 = 0, ended: u32 = 0, canceled: u32 = 0 };
        fn member(io: Io, shared: *Shared, work: usize) void {
            util.increment(&shared.started);
            defer util.increment(&shared.ended);
            spin(work);
            io.checkCancel() catch util.increment(&shared.canceled);
        }
        fn future(io: Io, work: usize) Io.Cancelable!void {
            spin(work);
            try io.sleep(.fromSeconds(60), .awake);
        }
        fn rounds(io: Io, seed: u64) void {
            var prng: std.Random.DefaultPrng = .init(seed);
            const random = prng.random();
            for (0..400) |_| {
                var shared: Shared = .{};
                var group: Io.Group = .init;
                const members = random.intRangeAtMost(u32, 1, 40);
                for (0..members) |_| group.async(io, member, .{ io, &shared, random.uintLessThan(usize, 300) });
                var futures: [6]Io.Future(Io.Cancelable!void) = undefined;
                for (&futures) |*fut| fut.* = io.concurrent(future, .{ io, random.uintLessThan(usize, 300) }) catch unreachable;
                spin(random.uintLessThan(usize, 2000));
                for (&futures) |*fut| if (fut.cancel(io)) |_| unreachable else |_| {};
                group.cancel(io);
                std.debug.assert(load(&shared.started) == members and load(&shared.ended) == members);
            }
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var drivers: [3]Io.Future(void) = undefined;
            for (&drivers, 1..) |*driver, i| driver.* = try io.concurrent(rounds, .{ io, i });
            rounds(io, 0);
            for (&drivers) |*driver| driver.await(io);
            try expectEqual(0, rt.live.load(.monotonic));
            for (0..5) |i| try expectEqual(0, rt.schedulerAt(i).offers.len.load(.monotonic));
        }
    };
    try util.withRuntime(.{ .workers = 5 }, S.f);
}

test "ready tasks and new ones take turns" {
    const S = struct {
        /// Two of these always have one that is ready.
        fn play(io: Io, mine: *Io.Semaphore, other: *Io.Semaphore, stop: *const bool) void {
            while (!@atomicLoad(bool, stop, .monotonic)) {
                mine.waitUncancelable(io);
                other.post(io);
            }
            other.post(io);
        }
        /// Each one starts the next, so there is always a new task.
        fn chain(io: Io, group: *Io.Group, stop: *const bool, length: *u32) void {
            util.increment(length);
            if (!@atomicLoad(bool, stop, .monotonic)) group.async(io, chain, .{ io, group, stop, length });
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var stop = false;
            var length: u32 = 0;
            var semaphores: [16][2]Io.Semaphore = @splat(@splat(.{}));
            var group: Io.Group = .init;
            for (&semaphores) |*pair| {
                group.async(io, play, .{ io, &pair[0], &pair[1], &stop });
                group.async(io, play, .{ io, &pair[1], &pair[0], &stop });
            }
            try util.sleepMs(io, 10); // until they wait on both workers
            for (&semaphores) |*pair| pair[0].post(io);
            group.async(io, chain, .{ io, &group, &stop, &length });
            const start = Io.Timestamp.now(io, .awake);
            try util.sleepMs(io, 50);
            const elapsed = util.elapsedMs(io, start);
            const reached = load(&length);
            @atomicStore(bool, &stop, true, .monotonic);
            try group.await(io);
            try expect(elapsed < 5_000);
            try expect(reached > 1000);
        }
    };
    try util.withRuntime(.{ .workers = 2 }, S.f);
}

test "a cancel request does not depend on a worker where the task was before" {
    const S = struct {
        const Shared = struct {
            group: Io.Group = .init,
            future: Io.Future(void) = undefined,
            offered: u32 = 0,
            ended: u32 = 0,
        };
        fn untilCanceled(io: Io, shared: *Shared) void {
            // Gives way, since the task that cancels may be on this worker.
            while (io.sleep(.zero, .awake)) |_| {} else |_| {}
            util.increment(&shared.ended);
        }
        /// Never looks at its messages before the others have ended.
        fn create(io: Io, shared: *Shared) void {
            shared.future = io.concurrent(untilCanceled, .{ io, shared }) catch unreachable;
            shared.group.concurrent(io, untilCanceled, .{ io, shared }) catch unreachable;
            @atomicStore(u32, &shared.offered, 1, .release);
            while (load(&shared.ended) != 2) std.atomic.spinLoopHint();
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..500) |i| {
                var shared: Shared = .{};
                var creator = try io.concurrent(create, .{ io, &shared });
                while (@atomicLoad(u32, &shared.offered, .acquire) == 0) std.atomic.spinLoopHint();
                // Sometimes they have started, sometimes they are about to move.
                spin(i % 100 * 20);
                shared.group.cancel(io);
                shared.future.cancel(io);
                creator.await(io);
            }
            // Nobody is left who would keep others from being summoned.
            try util.sleepMs(io, 20);
            try expectEqual(0, rt.searching.load(.monotonic));
        }
    };
    try util.withRuntime(.{ .workers = 4 }, S.f);
}
