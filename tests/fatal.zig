//! Mistakes that must stop the program in every build mode. The runner looks
//! for the text after "panics:" in the output.
const std = @import("std");
const Io = std.Io;
const backend = @import("backend");
const io = backend.io;

fn nothing() void {}

test "deinit with a task left, panics: tasks were neither awaited nor canceled" {
    _ = try io.concurrent(nothing, .{});
    backend.tearDown();
}

test "deinit on another thread, panics: must be deinitialized on its own thread" {
    const thread = try std.Thread.spawn(.{}, backend.tearDown, .{});
    thread.join();
}

test "await on another thread, panics: only on the thread of its runtime" {
    const S = struct {
        fn await(future: *Io.Future(void)) void {
            future.await(io);
        }
    };
    var future = try io.concurrent(nothing, .{});
    const thread = try std.Thread.spawn(.{}, S.await, .{&future});
    thread.join();
}

test "two runtimes on a thread, panics: this thread has a runtime already" {
    try backend.setUp(std.testing.allocator, .empty);
}

test "stack overflow, panics: Segmentation fault" {
    const S = struct {
        fn f(depth: u64) u64 {
            var frame: [4096]u8 = undefined;
            std.mem.doNotOptimizeAway(&frame);
            return if (depth == 0) 0 else 1 + f(depth - 1);
        }
    };
    var future = try io.concurrent(S.f, .{1 << 40});
    std.mem.doNotOptimizeAway(future.await(io));
}

test "deinit with a batch left, panics: a batch with pending operations was not canceled" {
    var buffers: [2][1]u8 = undefined;
    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    try startBatch(&batch, &buffers);
    backend.tearDown();
}

/// Starts two reads, of which only one can finish.
fn startBatch(batch: *Io.Batch, buffers: *[2][1]u8) !void {
    const linux = std.os.linux;
    var fds: [2][2]linux.fd_t = undefined;
    for (&fds) |*pair| _ = linux.pipe2(pair, .{});
    _ = linux.write(fds[0][1], "x", 1);
    for (&fds, buffers) |pair, *buffer| _ = batch.add(.{ .file_read_streaming = .{
        .file = .{ .handle = pair[0], .flags = .{ .nonblocking = false } },
        .data = &.{buffer},
    } });
    try batch.awaitConcurrent(io, .none);
}

test "a batch goes to another thread, panics: only be used on the thread that started them" {
    var buffers: [2][1]u8 = undefined;
    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    try startBatch(&batch, &buffers);
    const thread = try std.Thread.spawn(.{}, Io.Batch.cancel, .{ &batch, io });
    thread.join();
}

test "a group is used on two threads, panics: a group with tasks was used on another thread" {
    const S = struct {
        fn wait() void {
            io.sleep(.fromSeconds(60), .awake) catch {};
        }
    };
    var group: Io.Group = .init;
    try group.concurrent(io, S.wait, .{});
    const thread = try std.Thread.spawn(.{}, Io.Group.async, .{ &group, io, S.wait, .{} });
    thread.join();
}

test "stack overflow by one large frame, panics: Segmentation fault" {
    const S = struct {
        fn f(n: usize) u8 {
            var frame: [64 << 20]u8 = undefined;
            // Far below the guard region
            frame[n] = 1;
            std.mem.doNotOptimizeAway(&frame);
            return frame[n];
        }
    };
    var future = try io.concurrent(S.f, .{0});
    std.mem.doNotOptimizeAway(future.await(io));
}
