//! Calls that run on other threads, and processes.
const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectError = testing.expectError;
const zio = @import("zio");
const io = @import("backend").io;
const util = @import("util.zig");

test "every slot has an implementation" {
    var counts: std.EnumArray(zio.Runtime.Kind, u32) = .initFill(0);
    for (zio.Runtime.slots) |slot| counts.getPtr(slot.kind).* += 1;
    try expectEqual(@typeInfo(Io.VTable).@"struct".field_names.len, zio.Runtime.slots.len);
    try expectEqual(30, counts.get(.native));
    try expectEqual(26, counts.get(.direct));
}

/// Opening one end of a named pipe blocks until the other is opened.
const Fifo = struct {
    tmp: testing.TmpDir,

    fn init() !Fifo {
        const f: Fifo = .{ .tmp = testing.tmpDir(.{}) };
        for ([_][*:0]const u8{ "a", "b" }) |name| {
            const rc = linux.mknodat(f.tmp.dir.handle, name, linux.S.IFIFO | 0o600, 0);
            if (linux.errno(rc) != .SUCCESS) return error.Mkfifo;
        }
        return f;
    }

    fn open(f: *const Fifo, i: Io, name: []const u8, mode: Io.Dir.OpenFileOptions.Mode) !void {
        const file = try f.tmp.dir.openFile(i, name, .{ .mode = mode });
        file.close(i);
    }
};

test "timers go on during a blocking call" {
    var fifo: Fifo = try .init();
    defer fifo.tmp.cleanup();
    const S = struct {
        fn tick(n: *u32) Io.Cancelable!void {
            while (true) : (n.* += 1) try util.sleepMs(io, 1);
        }
        fn openLater(f: *const Fifo) !void {
            try util.sleepMs(io, 50);
            try f.open(io, "a", .write_only);
        }
    };
    var ticks: u32 = 0;
    var ticker = try io.concurrent(S.tick, .{&ticks});
    defer ticker.cancel(io) catch {};
    var opener = try io.concurrent(S.openLater, .{&fifo});
    try fifo.open(io, "a", .read_only);
    try opener.await(io);
    try expect(ticks >= 10);
}

test "canceling a blocking call" {
    var fifo: Fifo = try .init();
    defer fifo.tmp.cleanup();
    const S = struct {
        fn f(fi: *const Fifo) !void {
            try expectError(error.Canceled, fi.open(io, "a", .read_only));
            try io.checkCancel(); // delivered
        }
    };
    for (0..20) |i| {
        var future = try io.concurrent(S.f, .{&fifo});
        if (i % 2 == 0) try util.sleepMs(io, 1) else util.yield(io);
        try future.cancel(io);
    }
}

test "blocking calls that need one another" {
    try util.withRuntime(.{ .offload_limit = 1 }, struct {
        fn f(rt: *zio.Runtime) !void {
            const rio = rt.io();
            var fifo: Fifo = try .init();
            defer fifo.tmp.cleanup();
            var a = try rio.concurrent(Fifo.open, .{ &fifo, rio, "a", .read_only });
            var b = try rio.concurrent(Fifo.open, .{ &fifo, rio, "b", .read_only });
            var c = try rio.concurrent(Fifo.open, .{ &fifo, rio, "b", .write_only });
            var d = try rio.concurrent(Fifo.open, .{ &fifo, rio, "a", .write_only });
            try a.await(rio);
            try b.await(rio);
            try c.await(rio);
            try d.await(rio);
        }
    }.f);
}

test "many blocking calls" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const S = struct {
        fn f(dir: Io.Dir, i: u32, correct: *u32) !void {
            var name_buffer: [16]u8 = undefined;
            const name = try std.mem.print(&name_buffer, "{d}", .{i});
            try dir.writeFile(io, .{ .sub_path = name, .data = name });
            var buffer: [16]u8 = undefined;
            const text = try dir.readFile(io, name, &buffer);
            try testing.expectEqualStrings(name, text);
            try dir.deleteFile(io, name);
            try expectError(error.FileNotFound, dir.access(io, name, .{}));
            util.increment(correct);
        }
        fn orFail(dir: Io.Dir, i: u32, correct: *u32) void {
            f(dir, i, correct) catch |err| std.debug.print("{t}\n", .{err});
        }
    };
    var correct: u32 = 0;
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..300) |i| try group.concurrent(io, S.orFail, .{ tmp.dir, @intCast(i), &correct });
    try group.await(io);
    try expectEqual(300, correct);
}

test "waiting for children" {
    const start = Io.Timestamp.now(io, .awake);
    var children: [5]std.process.Child = undefined;
    for (&children) |*c| c.* = try std.process.spawn(io, .{ .argv = &.{ "sh", "-c", "sleep 0.1; exit 7" } });
    var futures: [5]Io.Future(std.process.Child.WaitError!std.process.Child.Term) = undefined;
    for (&futures, &children) |*f, *c| f.* = try io.concurrent(std.process.Child.wait, .{ c, io });
    for (&futures) |*f| try expectEqual(7, (try f.await(io)).exited);
    try expect(util.elapsedMs(io, start) >= 100);
}

test "a canceled wait leaves the child alone" {
    var child = try std.process.spawn(io, .{ .argv = &.{ "sleep", "60" }, .stdin = .ignore });
    var future = try io.concurrent(std.process.Child.wait, .{ &child, io });
    try util.sleepMs(io, 2);
    try expectError(error.Canceled, future.cancel(io));
    try expect(child.id != null);
    child.kill(io);
}

test "progress of a child" {
    // Where a parent would read the progress of this process
    const pipe: util.Pair = try .pipe();
    defer pipe.close();
    var buffer: [32]u8 = undefined;
    const variable = try std.mem.printSentinel(&buffer, "ZIG_PROGRESS={d}", .{pipe.fds[1]}, 0);
    const S = struct {
        fn f(rt: *zio.Runtime) !void {
            const root = std.Progress.start(rt.io(), .{});
            defer root.end();
            try testing.expect(root.index != .none);
            const node = root.start("child", 0);
            defer node.end();
            var child = try std.process.spawn(rt.io(), .{ .argv = &.{"/bin/true"}, .progress_node = node });
            try expectEqual(0, (try child.wait(rt.io())).exited);
        }
    };
    try util.withRuntime(.{ .environ = .{ .block = .{ .slice = &.{variable} } } }, S.f);
}

test "output of a child" {
    const result = try std.process.run(testing.allocator, io, .{
        .argv = &.{ "sh", "-c", "echo out; echo err >&2" },
    });
    defer testing.allocator.free(result.stdout);
    defer testing.allocator.free(result.stderr);
    try testing.expectEqualStrings("out\n", result.stdout);
    try testing.expectEqualStrings("err\n", result.stderr);
    try expectError(error.Timeout, std.process.run(testing.allocator, io, .{
        .argv = &.{ "sleep", "60" },
        .timeout = util.ms(20),
    }));
}

test "locking standard error" {
    const S = struct {
        fn f(holder: *?u32, i: u32, count: *u32) !void {
            _ = try io.lockStderr(&.{}, null);
            defer io.unlockStderr();
            try expectEqual(null, holder.*);
            holder.* = i;
            try util.sleepMs(io, 1);
            {
                // The holder may lock it again.
                _ = try io.lockStderr(&.{}, null);
                defer io.unlockStderr();
                try util.sleepMs(io, 1);
            }
            try expectEqual(i, holder.*);
            holder.* = null;
            count.* += 1;
        }
        fn orFail(holder: *?u32, i: u32, count: *u32) void {
            f(holder, i, count) catch {};
        }
        fn thread(holder: *?u32, i: u32, count: *u32) void {
            f(holder, i, count) catch {};
        }
        fn attempt() !bool {
            _ = try io.tryLockStderr(&.{}, null) orelse return false;
            io.unlockStderr();
            return true;
        }
    };
    var holder: ?u32 = null;
    var count: u32 = 0;
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..10) |i| try group.concurrent(io, S.orFail, .{ &holder, @intCast(i), &count });
    const t = try std.Thread.spawn(.{}, S.thread, .{ &holder, 100, &count });
    util.yield(io);
    try expect(!try S.attempt());
    try group.await(io);
    t.join();
    try expect(try S.attempt());
    try expectEqual(11, count);
}
