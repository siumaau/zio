//! Several workers with too few tasks, stacks or places of their own.
const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const linux = std.os.linux;
const zio = @import("zio");
const backend = @import("backend");
const util = @import("util.zig");
const Runtime = zio.Runtime;

fn load(ptr: *const u32) u32 {
    return @atomicLoad(u32, ptr, .monotonic);
}

const Counts = struct { started: u32 = 0, ended: u32 = 0 };
fn member(io: Io, group: *Io.Group, counts: *Counts, depth: u32) void {
    util.increment(&counts.started);
    defer util.increment(&counts.ended);
    if (depth != 0) for (0..2) |_| group.async(io, member, .{ io, group, counts, depth - 1 });
    if (depth % 2 == 0) io.sleep(.fromMicroseconds(3), .awake) catch {};
}
fn nested(io: Io, counts: *Counts) void {
    var inner: Io.Group = .init;
    for (0..3) |_| inner.async(io, member, .{ io, &inner, counts, 1 });
    inner.await(io) catch {};
}
fn check(io: Io, result: *Io.Cancelable!void) void {
    result.* = io.checkCancel();
}
fn driver(io: Io, seed: u64, go: *Io.Event) void {
    go.waitUncancelable(io);
    var prng: std.Random.DefaultPrng = .init(seed);
    const random = prng.random();
    for (0..600) |_| {
        var counts: Counts = .{};
        var group: Io.Group = .init;
        for (0..2) |_| {
            group.async(io, member, .{ io, &group, &counts, 2 });
            group.async(io, nested, .{ io, &counts });
            for (0..random.uintLessThan(u32, 500)) |_| std.atomic.spinLoopHint();
            if (random.boolean()) group.cancel(io) else group.await(io) catch unreachable;
            std.debug.assert(load(&counts.started) == load(&counts.ended));
            var fresh: Io.Cancelable!void = error.Canceled;
            group.async(io, check, .{ io, &fresh });
            group.await(io) catch unreachable;
            fresh catch @panic("a request outlived the tasks of the group");
        }
        std.debug.assert(load(&counts.started) == 2 * (7 + 9));
        group = undefined;
    }
}
fn drivers(rt: *Runtime) !void {
    const io = rt.io();
    var ds: [4]Io.Future(void) = undefined;
    var go: Io.Event = .unset;
    for (&ds, 0..) |*d, i| d.* = try io.concurrent(driver, .{ io, i, &go });
    go.set(io);
    for (&ds) |*d| d.await(io);
    try expectEqual(0, rt.live.load(.monotonic));
}

test "groups that run members inline" {
    for ([_]usize{ 4, 5, 6, 9, 14 }) |max| {
        try util.withRuntime(.{ .workers = 4, .placement = backend.placement, .max_tasks = max }, drivers);
        try util.withRuntime(.{ .workers = 3, .max_tasks = max }, drivers);
    }
}

test "stacks move between workers" {
    const S = struct {
        fn sleeper(io: Io, n: *u32) void {
            io.sleep(.fromMicroseconds(50), .awake) catch {};
            util.increment(n);
        }
        fn spawner(io: Io, n: *u32) void {
            for (0..60) |_| {
                var group: Io.Group = .init;
                for (0..40) |_| group.async(io, sleeper, .{ io, n });
                group.await(io) catch unreachable;
            }
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            var n: u32 = 0;
            var ds: [3]Io.Future(void) = undefined;
            for (&ds) |*d| d.* = try io.concurrent(spawner, .{ io, &n });
            spawner(io, &n);
            for (&ds) |*d| d.await(io);
            try expectEqual(4 * 60 * 40, load(&n));
        }
    };
    for ([_]usize{ 0, 1, 7, 8, 40, 200 }) |cached| {
        try util.withRuntime(.{ .workers = 4, .placement = backend.placement, .cached_stacks = cached }, S.f);
        try util.withRuntime(.{ .workers = 4, .cached_stacks = cached }, S.f);
    }
}

test "a batch with a device control moves" {
    const S = struct {
        const Shared = struct { batch: *Io.Batch, pipes: *const [2]util.Pair };
        fn read(io: Io, shared: Shared) !void {
            const batch = shared.batch;
            shared.pipes[1].write("b");
            while (batch.next() == null) try batch.awaitConcurrent(io, .none);
        }
        fn finish(io: Io, shared: Shared) void {
            shared.batch.cancel(io);
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..300) |i| {
                const pipes: [2]util.Pair = .{ try .pipe(), try .pipe() };
                defer for (pipes) |pipe| pipe.close();
                var buffers: [2][1]u8 = undefined;
                var storage: [3]Io.Operation.Storage = undefined;
                var batch: Io.Batch = .init(&storage);
                const vectors: [2][1][]u8 = .{ .{&buffers[0]}, .{&buffers[1]} };
                for (&pipes, &vectors) |pipe, *vector| _ = batch.add(.{ .file_read_streaming = .{
                    .file = pipe.file(0),
                    .data = vector,
                } });
                var n: c_int = 0;
                if (i % 3 != 0) _ = batch.add(.{ .device_io_control = .{ .file = pipes[0].file(0), .code = linux.T.FIONREAD, .arg = &n } });
                if (i % 5 != 0) pipes[0].write("a");
                if (i % 5 != 0 or i % 3 != 0) try batch.awaitConcurrent(io, .none);
                const shared: Shared = .{ .batch = &batch, .pipes = &pipes };
                if (i % 2 == 0) {
                    var future = try io.concurrent(read, .{ io, shared });
                    try future.await(io);
                    batch.cancel(io);
                } else {
                    var future = try io.concurrent(finish, .{ io, shared });
                    future.await(io);
                }
            }
        }
    };
    try util.withRuntime(.{ .workers = 4, .placement = backend.placement }, S.f);
}

test "canceling a task that runs others inline" {
    const S = struct {
        fn child(io: Io, seen: *u32) void {
            io.sleep(.fromMilliseconds(10_000), .awake) catch {
                util.increment(seen);
                return;
            };
        }
        fn parent(io: Io, seen: *u32, started: *u32) Io.Cancelable!void {
            util.increment(started);
            var fut = io.async(child, .{ io, seen });
            fut.await(io);
            var g: Io.Group = .init;
            g.async(io, child, .{ io, seen });
            try g.await(io);
            try io.checkCancel();
        }
        fn f(rt: *Runtime) !void {
            const io = rt.io();
            for (0..300) |i| {
                var seen: u32 = 0;
                var started: u32 = 0;
                var future = try io.concurrent(parent, .{ io, &seen, &started });
                while (load(&started) == 0) std.atomic.spinLoopHint();
                for (0..(i * 37) % 3000) |_| std.atomic.spinLoopHint();
                try testing.expectError(error.Canceled, future.cancel(io));
                try expect(load(&seen) >= 1);
            }
        }
    };
    try util.withRuntime(.{ .workers = 2, .placement = backend.placement, .max_tasks = 1 }, S.f);
}
