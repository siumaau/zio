//! Tests of schedulers and locks from the Go project (https://go.dev), adapted
//! from src/runtime, src/sync and src/context of Go 1.27.5. They are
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
