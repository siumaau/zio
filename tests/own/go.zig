//! Tests of schedulers and locks from the Go project (https://go.dev), adapted
//! from src/runtime, src/sync, src/context and src/net of Go 1.27.5. They are
//! licensed under the BSD license:
//!
//! Copyright 2009 The Go Authors.
//!
//! Redistribution and use in source and binary forms, with or without
//! modification, are permitted provided that the following conditions are
//! met:
//!
//!    * Redistributions of source code must retain the above copyright
//! notice, this list of conditions and the following disclaimer.
//!    * Redistributions in binary form must reproduce the above
//! copyright notice, this list of conditions and the following disclaimer
//! in the documentation and/or other materials provided with the
//! distribution.
//!    * Neither the name of Google LLC nor the names of its
//! contributors may be used to endorse or promote products derived from
//! this software without specific prior written permission.
//!
//! THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
//! "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
//! LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
//! A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
//! OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
//! SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
//! LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
//! DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
//! THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
//! (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
//! OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
// `TestCondSignalStealing` is missing. `Io.Condition` of Zig 0.17.1 does not promise
// what it checks: a task that starts to wait after a broadcast can take the signal
// of one that waited before. It fails on `Io.Threaded`, too.

const std = @import("std");
const Io = std.Io;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const backend = @import("backend");
const io = backend.io;
const util = @import("util.zig");

fn isSet(flag: *const bool) bool {
    return @atomicLoad(bool, flag, .monotonic);
}

fn set(flag: *bool) void {
    @atomicStore(bool, flag, true, .monotonic);
}

test "a timer fires although tasks are always ready (TestTimerFairness)" {
    const S = struct {
        fn send(queue: *Io.Queue(u8)) void {
            while (true) queue.putOne(io, 1) catch return;
        }
        fn receive(queue: *Io.Queue(u8)) void {
            while (true) _ = queue.getOne(io) catch return;
        }
    };
    var buffer: [1]u8 = undefined;
    var queue: Io.Queue(u8) = .init(&buffer);
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..2) |_| {
        try group.concurrent(io, S.send, .{&queue});
        try group.concurrent(io, S.receive, .{&queue});
    }
    const start = Io.Timestamp.now(io, .awake);
    try util.sleepMs(io, 20);
    try expect(util.elapsedMs(io, start) < 5_000);
    queue.close(io);
}

test "tasks take turns, however long they run (TestPingPongHog)" {
    const S = struct {
        fn run(work: u32, turns: *u32, stop: *const bool, mine: *Io.Semaphore, other: *Io.Semaphore) void {
            while (true) {
                mine.waitUncancelable(io);
                if (!isSet(stop)) for (0..work) |i| std.mem.doNotOptimizeAway(i);
                util.increment(turns);
                other.post(io);
                if (isSet(stop)) return;
            }
        }
    };
    // Without preemption only the numbers of turns can be equal, and only if
    // there is a single thread.
    if (backend.workers != 1) return error.SkipZigTest;
    var stop = false;
    var turns: [2]u32 = @splat(0);
    var semaphores: [2][2]Io.Semaphore = @splat(@splat(.{}));
    var group: Io.Group = .init;
    for ([_]u32{ 100_000, 100 }, &turns, &semaphores) |work, *n, *pair| {
        try group.concurrent(io, S.run, .{ work, n, &stop, &pair[0], &pair[1] });
        try group.concurrent(io, S.run, .{ work, n, &stop, &pair[1], &pair[0] });
        pair[0].post(io);
    }
    try util.sleepMs(io, 100);
    set(&stop);
    try group.await(io);
    try expect(turns[0] > 10);
    try expect(turns[0] / 2 <= turns[1] and turns[1] / 2 <= turns[0]);
}

test "a lock that is taken again and again (TestMutexFairness)" {
    const S = struct {
        fn hold(mutex: *Io.Mutex, stop: *const bool) void {
            while (!isSet(stop)) {
                mutex.lockUncancelable(io);
                defer mutex.unlock(io);
                io.sleep(.fromMicroseconds(100), .awake) catch unreachable;
            }
        }
        fn take(mutex: *Io.Mutex) Io.Cancelable!void {
            for (0..10) |_| {
                try io.sleep(.fromMicroseconds(100), .awake);
                try mutex.lock(io);
                mutex.unlock(io);
            }
        }
    };
    // `Io.Mutex` lets a thread that is running take the lock before one that was
    // just woken, so between threads this is a matter of luck, also on
    // `Io.Threaded`. On a single one it would never end without `Futex.patience`.
    if (backend.workers != 1) return error.SkipZigTest;
    var mutex: Io.Mutex = .init;
    var stop = false;
    var holder = try io.concurrent(S.hold, .{ &mutex, &stop });
    defer {
        set(&stop);
        holder.await(io);
    }
    var taker = try io.concurrent(S.take, .{&mutex});
    try util.sleepMs(io, 3_000);
    taker.cancel(io) catch return error.Starved;
}

test "canceling all of a tree at the same time (TestSimultaneousCancels)" {
    const S = struct {
        const fan_out = 3;
        /// Cancels its children while it is being canceled itself.
        fn node(depth: u32, started: *std.atomic.Value(u32), ended: *std.atomic.Value(u32), all: *Io.Event) void {
            defer _ = ended.fetchAdd(1, .monotonic);
            var children: [fan_out]?Io.Future(void) = @splat(null);
            if (depth != 0) for (&children) |*child| {
                child.* = io.concurrent(node, .{ depth - 1, started, ended, all }) catch unreachable;
            };
            if (started.fetchAdd(1, .monotonic) + 1 == total) all.set(io);
            // The nodes do not wait for their parents, so that all start at once.
            all.waitUncancelable(io);
            if (depth % 2 == 0) io.sleep(.fromSeconds(60), .awake) catch {};
            var order = [_]usize{ 0, 1, 2 };
            var prng: std.Random.DefaultPrng = .init(started.load(.monotonic) + ended.load(.monotonic));
            prng.random().shuffle(usize, &order);
            for (order) |i| if (children[i]) |*child| child.cancel(io);
        }
        const total = 1 + 3 + 9 + 27 + 81;
    };
    for (0..20) |_| {
        var started: std.atomic.Value(u32) = .init(0);
        var ended: std.atomic.Value(u32) = .init(0);
        var all: Io.Event = .unset;
        var root = try io.concurrent(S.node, .{ 4, &started, &ended, &all });
        try all.wait(io);
        root.cancel(io);
        try expectEqual(S.total, ended.load(.monotonic));
    }
}

test "a cancelation that causes another one (TestInterlockedCancels)" {
    const S = struct {
        fn child() Io.Cancelable!void {
            try io.sleep(.fromSeconds(60), .awake);
        }
        fn parent(canceled: *Io.Event) void {
            io.sleep(.fromSeconds(60), .awake) catch {};
            canceled.set(io);
        }
        fn watch(canceled: *Io.Event, future: *Io.Future(Io.Cancelable!void)) !void {
            try canceled.wait(io);
            try testing.expectError(error.Canceled, future.cancel(io));
        }
    };
    for (0..300) |_| {
        var canceled: Io.Event = .unset;
        var child = try io.concurrent(S.child, .{});
        var parent = try io.concurrent(S.parent, .{&canceled});
        var watcher = try io.concurrent(S.watch, .{ &canceled, &child });
        parent.cancel(io);
        try watcher.await(io);
    }
}

// Timeouts belong to an operation in Zig, not to a connection as in Go. So these
// tests have in common with their originals what they are about.

fn micros(n: i64) Io.Timeout {
    return .{ .duration = .{ .raw = .fromMicroseconds(n), .clock = .awake } };
}

test "reads with timeouts of any length (TestVariousDeadlines, TestReadTimeoutFluctuation)" {
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try address.listen(io, .{});
    defer server.deinit(io);
    const client = try server.socket.address.connect(io, .{ .mode = .stream });
    defer client.close(io);
    const peer = try server.accept(io);
    defer peer.close(io);
    var buffer: [8]u8 = undefined;
    var vectors = [_][]u8{&buffer};
    const read: Io.Operation = .{ .net_read = .{ .socket_handle = client.socket.handle, .data = &vectors } };
    for ([_]i96{ -5_000_000_000, 0, 1, 2, 5, 50, 200, 750, 1_000, 5_000, 25_000, 250_000, 1_000_000, 5_000_000, 100_000_000 }) |ns| {
        for (0..3) |_| {
            const start = Io.Timestamp.now(io, .awake);
            const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromNanoseconds(ns), .clock = .awake } };
            try testing.expectError(error.Timeout, io.operateTimeout(read, timeout));
            const elapsed = start.untilNow(io, .awake).toNanoseconds();
            try expect(elapsed >= ns);
            try expect(elapsed < 10_000_000_000);
        }
        // None of the reads that timed out takes what comes later.
        var writer = peer.writer(io, &.{});
        try writer.interface.writeAll("later");
        const result = try (try io.operateTimeout(read, .{ .duration = .{ .raw = .fromSeconds(60), .clock = .awake } })).net_read;
        try testing.expectEqualStrings("later", buffer[0..result.data_len]);
    }
}

test "timeouts that race with reads and writes lose nothing (TestReadWriteDeadlineRace)" {
    const S = struct {
        const total = 2 << 20;

        /// The value of a byte tells its position.
        fn valueAt(i: usize) u8 {
            return @truncate(i *% 0x9e37 >> 7);
        }
        fn waitFor(timeouts: *const u32) !void {
            while (@atomicLoad(u32, timeouts, .monotonic) == 0) try util.sleepMs(io, 1);
        }
        fn write(file: Io.File, timeouts: *u32, timeouts_of_reader: *const u32) !void {
            var chunk: [2048]u8 = undefined;
            var prng: std.Random.DefaultPrng = .init(1);
            var position: usize = 0;
            while (position < total) {
                const len = @min(prng.random().intRangeAtMost(usize, 1, chunk.len), total - position);
                for (chunk[0..len], position..) |*byte, i| byte.* = valueAt(i);
                const result = io.operateTimeout(.{ .file_write_streaming = .{
                    .file = file,
                    .data = &.{chunk[0..len]},
                } }, micros(prng.random().uintLessThan(u32, 20))) catch |err| switch (err) {
                    error.Timeout => {
                        util.increment(timeouts);
                        continue; // so nothing was written
                    },
                    else => |e| return e,
                };
                const half = total / 2;
                const was_before = position < half;
                position += try result.file_write_streaming;
                // The reader is certain to run out of data.
                if (was_before and position >= half) try waitFor(timeouts_of_reader);
                // Now and then the other one has to wait.
                if (prng.random().uintLessThan(u32, 50) == 0) try util.sleepMs(io, 1);
            }
        }
        fn read(file: Io.File, timeouts: *u32, timeouts_of_writer: *const u32) !void {
            // The writer is certain to run out of space.
            try waitFor(timeouts_of_writer);
            var chunk: [2048]u8 = undefined;
            var prng: std.Random.DefaultPrng = .init(2);
            var position: usize = 0;
            while (position < total) {
                const len = prng.random().intRangeAtMost(usize, 1, chunk.len);
                const result = io.operateTimeout(.{ .file_read_streaming = .{
                    .file = file,
                    .data = &.{chunk[0..len]},
                } }, micros(prng.random().uintLessThan(u32, 20))) catch |err| switch (err) {
                    error.Timeout => {
                        util.increment(timeouts);
                        continue;
                    },
                    else => |e| return e,
                };
                const n = try result.file_read_streaming;
                for (chunk[0..n], position..) |byte, i| try expectEqual(valueAt(i), byte);
                position += n;
                if (prng.random().uintLessThan(u32, 50) == 0) try util.sleepMs(io, 1);
            }
            try expectEqual(total, position);
        }
    };
    for ([_]util.Pair{ try .pipe(), try .socket(std.os.linux.SOCK.STREAM) }) |pair| {
        defer pair.close();
        var timeouts: [2]u32 = @splat(0);
        var writer = try io.concurrent(S.write, .{ pair.file(1), &timeouts[0], &timeouts[1] });
        var reader = try io.concurrent(S.read, .{ pair.file(0), &timeouts[1], &timeouts[0] });
        try reader.await(io);
        try writer.await(io);
    }
}

test "a byte that arrives when the time is up" {
    const S = struct {
        const rounds = 4000;
        const timeout_us = 60;

        fn now() i96 {
            return Io.Timestamp.now(io, .awake).nanoseconds;
        }
        /// On a thread, since it has to be at work at the very same moment.
        fn write(pair: util.Pair, round: *std.atomic.Value(u32)) void {
            var prng: std.Random.DefaultPrng = .init(5);
            for (1..rounds + 1) |i| {
                while (round.load(.acquire) != i) std.atomic.spinLoopHint();
                const at = now() + (timeout_us - 30 + prng.random().uintLessThan(u32, 100)) * std.time.ns_per_us;
                while (now() < at) std.atomic.spinLoopHint();
                pair.write(&.{@truncate(i)});
            }
        }
    };
    const pair: util.Pair = try .pipe();
    defer pair.close();
    var round: std.atomic.Value(u32) = .init(0);
    const thread = try std.Thread.spawn(.{}, S.write, .{ pair, &round });
    var buffer: [1]u8 = undefined;
    const read: Io.Operation = .{ .file_read_streaming = .{ .file = pair.file(0), .data = &.{&buffer} } };
    var lost: u32 = 0;
    for (1..S.rounds + 1) |i| {
        round.store(@intCast(i), .release);
        const result = io.operateTimeout(read, micros(S.timeout_us)) catch |err| again: {
            if (err != error.Timeout) return err;
            break :again io.operateTimeout(read, util.ms(2_000)) catch {
                lost += 1;
                if (lost == 3) break;
                continue;
            };
        };
        try expectEqual(1, try result.file_read_streaming);
        try expectEqual(@as(u8, @truncate(i)), buffer[0]);
    }
    if (lost != 0) std.process.exit(1); // the thread is still waiting
    thread.join();
}

test "timeouts that race with datagrams lose none (TestReadFromTimeout)" {
    const S = struct {
        const total = 5000;
        fn send(socket: *const Io.net.Socket, to: *const Io.net.IpAddress, window: *Io.Semaphore) !void {
            var prng: std.Random.DefaultPrng = .init(3);
            for (0..total) |i| {
                // The kernel drops them if there are too many.
                try window.wait(io);
                const number: u32 = @intCast(i);
                try socket.send(io, to, std.mem.asBytes(&number));
                if (prng.random().uintLessThan(u32, 4) == 0) try io.sleep(.fromMicroseconds(5), .awake);
            }
        }
    };
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    const receiver = try address.bind(io, .{ .mode = .dgram });
    defer receiver.close(io);
    const sender = try address.bind(io, .{ .mode = .dgram });
    defer sender.close(io);
    var window: Io.Semaphore = .{ .permits = 32 };
    var future = try io.concurrent(S.send, .{ &sender, &receiver.address, &window });
    defer future.cancel(io) catch {};
    const start = Io.Timestamp.now(io, .awake);
    var prng: std.Random.DefaultPrng = .init(4);
    var next: u32 = 0;
    while (next < S.total) {
        var buffer: [8]u8 = undefined;
        const message = receiver.receiveTimeout(io, &buffer, micros(prng.random().uintLessThan(u32, 20))) catch |err| switch (err) {
            error.Timeout => {
                try expect(util.elapsedMs(io, start) < 15_000); // one was lost
                continue;
            },
            else => |e| return e,
        };
        try expectEqual(next, std.mem.bytesToValue(u32, message.data[0..4]));
        next += 1;
        window.post(io);
    }
    try future.await(io);
}
