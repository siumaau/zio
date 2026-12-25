//! Small benchmarks. Each prints the median, the lowest and the highest rate
//! of several rounds.
const std = @import("std");
const Io = std.Io;
const backend = @import("backend");

const rounds = 7;
const message_size = 64;

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    const filter = if (args.len > 1) args[1] else "";
    const gpa = std.heap.smp_allocator;
    try backend.setUp(gpa, init.minimal.environ);
    defer backend.tearDown();
    const io = backend.direct;

    inline for (.{
        .{ "spawn and await", spawn, .{20_000} },
        .{ "group of 1000 tasks", groups, .{100} },
        .{ "switch between two tasks", pingPong, .{50_000} },
        .{ "TCP echo, 1 connection", echo, .{ 1, 10_000 } },
        .{ "TCP echo, 64 connections", echo, .{ 64, 500 } },
        .{ "TCP echo, 512 connections", echo, .{ 512, 100 } },
        .{ "4 KiB file reads, 1 task", fileReads, .{ 1, 30_000 } },
        .{ "4 KiB file reads, 64 tasks", fileReads, .{ 64, 1_000 } },
    }) |b| if (std.mem.find(u8, b[0], filter) != null) {
        var rates: [rounds]f64 = undefined;
        var failed: ?anyerror = null;
        // The first round is a warm-up.
        for (0..rounds + 1) |i| {
            const start = Io.Timestamp.now(init.io, .awake);
            const count = @call(.auto, b[1], .{io} ++ b[2]) catch |err| {
                failed = err;
                break;
            };
            const ns = start.durationTo(Io.Timestamp.now(init.io, .awake)).nanoseconds;
            if (i != 0) rates[i - 1] = @as(f64, @floatFromInt(count)) * std.time.ns_per_s / @as(f64, @floatFromInt(ns));
        }
        if (failed) |err| {
            std.debug.print("{s}\t{s}\t{t}\n", .{ backend.name, b[0], err });
        } else {
            std.mem.sort(f64, &rates, {}, std.sort.asc(f64));
            std.debug.print("{s}\t{s}\t{d:.0}\t{d:.0}\t{d:.0}\n", .{
                backend.name, b[0], rates[rounds / 2], rates[0], rates[rounds - 1],
            });
        }
    };
}

fn nothing() void {}

fn spawn(io: Io, n: usize) !usize {
    for (0..n) |_| {
        var future = try io.concurrent(nothing, .{});
        future.await(io);
    }
    return n;
}

fn groups(io: Io, n: usize) !usize {
    for (0..n) |_| {
        var group: Io.Group = .init;
        for (0..1000) |_| group.async(io, nothing, .{});
        try group.await(io);
    }
    return n * 1000;
}

fn pingPong(io: Io, n: usize) !usize {
    const S = struct {
        fn answer(i: Io, a: *Io.Semaphore, b: *Io.Semaphore, count: usize) !void {
            for (0..count) |_| {
                try a.wait(i);
                b.post(i);
            }
        }
    };
    var a: Io.Semaphore = .{};
    var b: Io.Semaphore = .{};
    var future = try io.concurrent(S.answer, .{ io, &a, &b, n });
    defer future.cancel(io) catch {};
    for (0..n) |_| {
        a.post(io);
        try b.wait(io);
    }
    return n;
}

/// Client and server run in the same runtime.
fn echo(io: Io, connections: usize, n: usize) !usize {
    const S = struct {
        fn serve(i: Io, server: *Io.net.Server, count: usize) !void {
            var group: Io.Group = .init;
            defer group.cancel(i);
            for (0..count) |_| {
                const stream = try server.accept(i);
                errdefer stream.close(i);
                try group.concurrent(i, handle, .{ i, stream });
            }
            try group.await(i);
        }
        fn handle(i: Io, stream: Io.net.Stream) void {
            defer stream.close(i);
            transfer(i, stream, null) catch {};
        }
        fn client(i: Io, address: Io.net.IpAddress, count: usize, completed: *std.atomic.Value(usize)) void {
            const stream = address.connect(i, .{ .mode = .stream }) catch return;
            defer stream.close(i);
            transfer(i, stream, count) catch return;
            _ = completed.fetchAdd(count, .monotonic);
        }
        /// Sends first if there is a limit, otherwise answers until the end.
        fn transfer(i: Io, stream: Io.net.Stream, limit: ?usize) !void {
            var read_buffer: [message_size]u8 = undefined;
            var message: [message_size]u8 = @splat('x');
            var reader = stream.reader(i, &read_buffer);
            var writer = stream.writer(i, &.{});
            var done: usize = 0;
            while (limit == null or done < limit.?) : (done += 1) {
                if (limit != null) try writer.interface.writeAll(&message);
                try reader.interface.readSliceAll(&message);
                if (limit == null) try writer.interface.writeAll(&message);
            }
        }
    };
    const loopback: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try loopback.listen(io, .{ .kernel_backlog = 1024 });
    defer server.deinit(io);
    var serving = try io.concurrent(S.serve, .{ io, &server, connections });
    defer serving.cancel(io) catch {};
    var completed: std.atomic.Value(usize) = .init(0);
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..connections) |_| try group.concurrent(io, S.client, .{ io, server.socket.address, n, &completed });
    try group.await(io);
    if (completed.load(.monotonic) != connections * n) return error.Incomplete;
    return connections * n;
}

/// From the page cache.
fn fileReads(io: Io, tasks: usize, n: usize) !usize {
    const size = 4096;
    const blocks = 256;
    const S = struct {
        fn read(i: Io, file: Io.File, count: usize, completed: *std.atomic.Value(usize)) void {
            var buffer: [size]u8 = undefined;
            for (0..count) |k| {
                const got = file.readPositional(i, &.{&buffer}, (k * 7 % blocks) * size) catch return;
                if (got != size) return;
            }
            _ = completed.fetchAdd(count, .monotonic);
        }
    };
    const path = "bench.tmp";
    const file = try Io.Dir.cwd().createFile(io, path, .{ .read = true });
    defer Io.Dir.cwd().deleteFile(io, path) catch {};
    defer file.close(io);
    const block: [size]u8 = @splat('x');
    for (0..blocks) |k| try file.writePositionalAll(io, &block, k * size);
    var completed: std.atomic.Value(usize) = .init(0);
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..tasks) |_| try group.concurrent(io, S.read, .{ io, file, n, &completed });
    try group.await(io);
    if (completed.load(.monotonic) != tasks * n) return error.Incomplete;
    return tasks * n;
}
