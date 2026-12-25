//! Operations, batches and files.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const linux = std.os.linux;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectError = testing.expectError;
const expectEqualStrings = testing.expectEqualStrings;
const zio = @import("zio");
const io = @import("backend").io;
const util = @import("util.zig");
const Pair = util.Pair;

fn readOperation(file: Io.File, data: []const []u8) Io.Operation {
    return .{ .file_read_streaming = .{ .file = file, .data = data } };
}

test "canceling a read from a pipe" {
    const pipe: Pair = try .pipe();
    defer pipe.close();
    const S = struct {
        fn f(file: Io.File) !usize {
            var buffer: [10]u8 = undefined;
            return file.readStreaming(io, &.{&buffer});
        }
    };
    var future = try io.concurrent(S.f, .{pipe.file(0)});
    util.yield(io);
    try expectError(error.Canceled, future.cancel(io));
    // Nothing was taken from the pipe later on.
    pipe.write("x");
    try expectEqual(1, try S.f(pipe.file(0)));
}

test "more buffers than one request can take" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "f", .{ .read = true });
    defer file.close(io);
    var expected: std.ArrayList(u8) = .empty;
    defer expected.deinit(testing.allocator);
    var buffer: [7]u8 = undefined;
    var writer = file.writer(io, &buffer);
    const parts = [_][]const u8{ "a", "", "bc", "def", "0123456789" };
    for (0..30) |_| {
        var many: [40][]const u8 = undefined;
        for (&many, 0..) |*m, i| m.* = parts[i % parts.len];
        try writer.interface.writeVecAll(&many);
        for (0..8) |_| for (parts) |part| try expected.appendSlice(testing.allocator, part);
    }
    try writer.interface.splatByteAll('z', 5000);
    try expected.appendNTimes(testing.allocator, 'z', 5000);
    try writer.interface.splatBytesAll("xy", 300);
    for (0..300) |_| try expected.appendSlice(testing.allocator, "xy");
    try writer.interface.flush();
    try file.sync(io);

    const actual = try testing.allocator.alloc(u8, expected.items.len + 1);
    defer testing.allocator.free(actual);
    try expectEqual(expected.items.len, try file.readPositionalAll(io, actual, 0));
    try expectEqualStrings(expected.items, actual[0..expected.items.len]);

    var small: [40][3]u8 = undefined;
    var slices: [40][]u8 = undefined;
    for (&small, &slices) |*s, *slice| slice.* = s;
    const n = try file.readPositional(io, &slices, 5);
    try expect(n > 0 and n % 3 == 0);
    try expectEqualStrings(expected.items[5..][0..n], @as([*]u8, @ptrCast(&small))[0..n]);
}

test "errors of files" {
    const pipe: Pair = try .pipe();
    var buffer: [1]u8 = undefined;
    try expectError(error.Unseekable, pipe.file(0).readPositional(io, &.{&buffer}, 0));
    try expectError(error.Unseekable, pipe.file(1).writePositional(io, &.{"x"}, 0));
    try expectError(error.NotOpenForReading, pipe.file(1).readStreaming(io, &.{&buffer}));
    _ = linux.close(pipe.fds[1]);
    try expectError(error.EndOfStream, pipe.file(0).readStreaming(io, &.{&buffer}));
    _ = linux.close(pipe.fds[0]);
    const dir = try Io.Dir.cwd().openFile(io, ".", .{});
    defer dir.close(io);
    try expectError(error.IsDir, dir.readPositional(io, &.{&buffer}, 0));
    try expectError(error.IsDir, dir.readStreaming(io, &.{&buffer}));
}

test "a batch after its timeout" {
    var pipes: [3]Pair = undefined;
    for (&pipes) |*p| p.* = try .pipe();
    defer for (pipes) |p| p.close();
    var buffers: [3][8]u8 = undefined;
    var slices: [3][1][]u8 = undefined;
    var storage: [3]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);
    for (&pipes, &buffers, &slices) |p, *b, *s| {
        s[0] = b;
        _ = batch.add(readOperation(p.file(0), s));
    }
    for (0..3) |_| try expectError(error.Timeout, batch.awaitConcurrent(io, util.ms(1)));
    // The operations go on.
    pipes[1].write("one");
    try batch.awaitConcurrent(io, util.ms(60_000));
    const completion = batch.next().?;
    try expectEqual(1, completion.index);
    try expectEqual(3, try completion.result.file_read_streaming);
    try expectEqual(null, batch.next());
    // The index can be used again, while the others are still pending.
    batch.addAt(1, readOperation(pipes[1].file(0), &slices[1]));
    pipes[0].write("a");
    pipes[1].write("bb");
    pipes[2].write("ccc");
    var seen: u32 = 0;
    while (seen < 3) {
        try batch.awaitAsync(io);
        while (batch.next()) |c| : (seen += 1) {
            try expectEqual(c.index + 1, try c.result.file_read_streaming);
        }
    }
}

test "a batch that is dropped after awaitAsync" {
    const pipe: Pair = try .pipe();
    defer pipe.close();
    const other: Pair = try .pipe();
    defer other.close();
    pipe.write("x");
    var a: [1]u8 = @splat(0);
    var b: [1]u8 = @splat(0);
    {
        var storage: [2]Io.Operation.Storage = undefined;
        var batch: Io.Batch = .init(&storage);
        _ = batch.add(readOperation(pipe.file(0), &.{&a}));
        _ = batch.add(readOperation(other.file(0), &.{&b}));
        try batch.awaitAsync(io);
        try expectEqual(0, batch.next().?.index);
    }
    other.write("y");
    try util.sleepMs(io, 1);
    try expectEqual(0, b[0]);
}

test "a batch that is dropped because of an earlier cancel request" {
    const S = struct {
        fn f(pipe: Pair, other: Pair, buffers: *[2][1]u8, how: enum { async, concurrent }) !void {
            var storage: [2]Io.Operation.Storage = undefined;
            var batch: Io.Batch = .init(&storage);
            _ = batch.add(readOperation(pipe.file(0), &.{&buffers[0]}));
            _ = batch.add(readOperation(other.file(0), &.{&buffers[1]}));
            try batch.awaitConcurrent(io, .none);
            try expectEqual(0, batch.next().?.index);
            // Pending again, so the next call starts with it.
            try expectError(error.Canceled, util.sleepMs(io, 60_000));
            io.recancel();
            try expectError(error.Canceled, switch (how) {
                .async => batch.awaitAsync(io),
                .concurrent => batch.awaitConcurrent(io, .none),
            });
            // Dropped without cancel, as `Io.operateTimeout` does.
        }
    };
    inline for (.{ .async, .concurrent }) |how| {
        const pipe: Pair = try .pipe();
        defer pipe.close();
        const other: Pair = try .pipe();
        defer other.close();
        pipe.write("x");
        var buffers: [2][1]u8 = @splat(@splat(0));
        var future = try io.concurrent(S.f, .{ pipe, other, &buffers, how });
        try util.sleepMs(io, 2);
        try future.cancel(io);
        other.write("y");
        try util.sleepMs(io, 1);
        try expectEqual(0, buffers[1][0]);
    }
}

test "a batch that comes from another thread" {
    const n = 100;
    const pipe: Pair = try .pipe();
    defer pipe.close();
    var buffer: [1]u8 = undefined;
    var storage: [n]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    const S = struct {
        fn timeOut(b: *Io.Batch) void {
            if (b.awaitConcurrent(io, util.ms(1))) |_| unreachable else |_| {}
        }
        fn f(b: *Io.Batch, p: Pair, data: []const []u8) void {
            for (0..n) |_| _ = b.add(readOperation(p.file(0), data));
            b.awaitConcurrent(io, util.ms(1)) catch {};
            const bytes: [n]u8 = @splat('x');
            p.write(&bytes);
            var done: u32 = 0;
            while (done < n) {
                b.awaitConcurrent(io, .none) catch unreachable;
                while (b.next()) |_| done += 1;
            }
        }
    };
    {
        const thread = try std.Thread.spawn(.{}, S.f, .{ &batch, pipe, &.{&buffer} });
        thread.join();
    }
    {
        // Comes back with operations that have not finished.
        for (0..n) |_| _ = batch.add(readOperation(pipe.file(0), &.{&buffer}));
        const thread = try std.Thread.spawn(.{}, S.timeOut, .{&batch});
        thread.join();
    }
    try expectError(error.Timeout, batch.awaitConcurrent(io, util.ms(1)));
    pipe.write("x");
    try batch.awaitConcurrent(io, util.ms(60_000));
    batch.cancel(io);
    {
        // Dropped after the error. The runner looks for leaks.
        var dropped: [n]Io.Operation.Storage = undefined;
        batch = .init(&dropped);
        for (0..n) |_| _ = batch.add(readOperation(pipe.file(0), &.{&buffer}));
        const thread = try std.Thread.spawn(.{}, S.timeOut, .{&batch});
        thread.join();
    }
}

test "timeout of a batch on another thread" {
    const S = struct {
        fn run(result: *anyerror!void) void {
            result.* = f();
        }
        fn f() !void {
            // Both reads look possible, but there is something for one only.
            const pipe: Pair = try .pipe();
            defer pipe.close();
            pipe.write("x");
            var buffers: [2][1]u8 = undefined;
            var storage: [2]Io.Operation.Storage = undefined;
            var batch: Io.Batch = .init(&storage);
            defer batch.cancel(io);
            for (&buffers) |*b| _ = batch.add(readOperation(pipe.file(0), &.{b}));
            try batch.awaitConcurrent(io, util.ms(60_000));
            try expectEqual(1, try batch.next().?.result.file_read_streaming);
            try expectEqual(null, batch.next());
            const start = Io.Timestamp.now(io, .awake);
            try expectError(error.Timeout, batch.awaitConcurrent(io, util.ms(20)));
            try expect(util.elapsedMs(io, start) >= 20);
            pipe.write("y");
            try batch.awaitAsync(io);
            try expectEqual(1, try batch.next().?.result.file_read_streaming);
        }
    };
    var result: anyerror!void = undefined;
    const thread = try std.Thread.spawn(.{}, S.run, .{&result});
    thread.join();
    try result;
}

test "writing only a header on another thread" {
    const S = struct {
        fn run(result: *anyerror!void) void {
            result.* = f();
        }
        fn f() !void {
            const pipe: Pair = try .pipe();
            defer pipe.close();
            const server_address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
            var server = try server_address.listen(io, .{});
            defer server.deinit(io);
            const client = try server.socket.address.connect(io, .{ .mode = .stream });
            defer client.close(io);
            const accepted = try server.accept(io);
            defer accepted.close(io);

            const file_write: Io.Operation = .{ .file_write_streaming = .{
                .file = pipe.file(1),
                .header = "hello",
                .data = &.{},
                .splat = 1,
            } };
            const net_write: Io.Operation = .{ .net_write = .{
                .socket_handle = client.socket.handle,
                .header = "hello",
                .data = &.{},
                .splat = 1,
            } };
            try expectEqual(5, try (try io.operate(file_write)).file_write_streaming);
            try expectEqual(5, try (try io.operate(net_write)).net_write);
            // In a batch
            const timeout = util.ms(60_000);
            try expectEqual(5, try (try io.operateTimeout(file_write, timeout)).file_write_streaming);
            try expectEqual(5, try (try io.operateTimeout(net_write, timeout)).net_write);

            var buffer: [16]u8 = undefined;
            const n = try pipe.file(0).readStreaming(io, &.{&buffer});
            try std.testing.expectEqualStrings("hellohello", buffer[0..n]);

            var tmp = std.testing.tmpDir(.{});
            defer tmp.cleanup();
            const file = try tmp.dir.createFile(io, "f", .{ .read = true });
            defer file.close(io);
            try expectEqual(5, try io.vtable.fileWritePositional(io.userdata, file, "hello", &.{}, 1, 0));
            const m = try file.readPositional(io, &.{&buffer}, 0);
            try std.testing.expectEqualStrings("hello", buffer[0..m]);
        }
    };
    var result: anyerror!void = undefined;
    const thread = try std.Thread.spawn(.{}, S.run, .{&result});
    thread.join();
    try result;
}

test "canceling a batch" {
    const pipe: Pair = try .pipe();
    defer pipe.close();
    const other: Pair = try .pipe();
    defer other.close();
    var a: [8]u8 = undefined;
    var b: [8]u8 = undefined;
    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    _ = batch.add(readOperation(pipe.file(0), &.{&a}));
    _ = batch.add(readOperation(other.file(0), &.{&b}));
    try expectError(error.Timeout, batch.awaitConcurrent(io, util.ms(1)));
    batch.cancel(io);
    try expectEqual(null, batch.next());
    for (0..2) |_| _ = batch.add(readOperation(pipe.file(0), &.{&a}));
    pipe.write("12345678");
    try batch.awaitConcurrent(io, .none);
    batch.cancel(io);
    try expect(batch.next() != null);
    try expectEqual(null, batch.next());
}

test "canceling a task that waits for a batch" {
    const S = struct {
        fn f(pipe: Pair) !void {
            var buffer: [8]u8 = undefined;
            var storage: [1]Io.Operation.Storage = undefined;
            var batch: Io.Batch = .init(&storage);
            defer batch.cancel(io);
            _ = batch.add(readOperation(pipe.file(0), &.{&buffer}));
            try expectError(error.Canceled, batch.awaitAsync(io));
            pipe.write("late");
            try batch.awaitAsync(io);
            try expectEqual(4, try batch.next().?.result.file_read_streaming);
        }
    };
    const pipe: Pair = try .pipe();
    defer pipe.close();
    var future = try io.concurrent(S.f, .{pipe});
    util.yield(io);
    try future.cancel(io);
}

test "a batch without memory" {
    try util.withRuntime(.{}, struct {
        fn f(rt: *zio.Runtime) !void {
            const saved = rt.gpa;
            defer rt.gpa = saved;
            const pipe: Pair = try .pipe();
            defer pipe.close();
            pipe.write("abc");
            for (0..2) |fail_index| {
                var failing: testing.FailingAllocator = .init(saved, .{ .fail_index = fail_index });
                rt.gpa = failing.allocator();
                var buffer: [1]u8 = undefined;
                var storage: [1]Io.Operation.Storage = undefined;
                var batch: Io.Batch = .init(&storage);
                defer batch.cancel(rt.io());
                _ = batch.add(readOperation(pipe.file(0), &.{&buffer}));
                try expectError(error.ConcurrencyUnavailable, batch.awaitConcurrent(rt.io(), .none));
                // Does without concurrency.
                try batch.awaitAsync(rt.io());
                try expectEqual(1, try batch.next().?.result.file_read_streaming);
            }
        }
    }.f);
}

test "more operations than the ring has entries" {
    try util.withRuntime(.{ .ring_entries = 2 }, struct {
        fn f(rt: *zio.Runtime) !void {
            const rio = rt.io();
            const pipe: Pair = try .pipe();
            defer pipe.close();
            const n = 500;
            var buffers: [n][1]u8 = undefined;
            var slices: [n][1][]u8 = undefined;
            var storage: [n]Io.Operation.Storage = undefined;
            var batch: Io.Batch = .init(&storage);
            defer batch.cancel(rio);
            for (&buffers, &slices) |*b, *s| {
                s[0] = b;
                _ = batch.add(readOperation(pipe.file(0), s));
            }
            try expectError(error.Timeout, batch.awaitConcurrent(rio, util.ms(1)));
            const bytes: [n]u8 = @splat('x');
            pipe.write(&bytes);
            var done: usize = 0;
            while (done < n) {
                try batch.awaitConcurrent(rio, util.ms(60_000));
                while (batch.next()) |_| done += 1;
            }
        }
    }.f);
}

/// A descriptor with a device control that blocks until a system call is
/// reported, which never happens.
fn seccompListener() !linux.fd_t {
    const Instruction = extern struct { code: u16, jt: u8 = 0, jf: u8 = 0, k: u32 };
    const Program = extern struct { len: u16, filter: [*]const Instruction };
    const allow = [_]Instruction{.{ .code = 0x06, .k = 0x7fff0000 }}; // SECCOMP_RET_ALLOW
    const program: Program = .{ .len = allow.len, .filter = &allow };
    if (linux.errno(linux.prctl(@backingInt(linux.PR.SET_NO_NEW_PRIVS), 1, 0, 0, 0)) != .SUCCESS)
        return error.Prctl;
    // SECCOMP_SET_MODE_FILTER, SECCOMP_FILTER_FLAG_NEW_LISTENER
    const rc = linux.seccomp(1, 8, &program);
    if (linux.errno(rc) != .SUCCESS) return error.Seccomp;
    return @intCast(rc);
}

test "a device control that blocks" {
    const listener = try seccompListener();
    defer _ = linux.close(listener);
    var notification: [80]u8 align(8) = @splat(0);
    const operation: Io.Operation = .{
        .device_io_control = .{
            .file = .{ .handle = listener, .flags = .{ .nonblocking = false } },
            .code = 0xc0502100, // SECCOMP_IOCTL_NOTIF_RECV
            .arg = &notification,
        },
    };
    // Alone, with a deadline
    const start = Io.Timestamp.now(io, .awake);
    try expectError(error.Timeout, io.operateTimeout(operation, util.ms(20)));
    try expect(util.elapsedMs(io, start) >= 20);

    // Does not hold up others in a batch.
    const pipe: Pair = try .pipe();
    defer pipe.close();
    pipe.write("x");
    var buffer: [1]u8 = undefined;
    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);
    _ = batch.add(operation);
    _ = batch.add(readOperation(pipe.file(0), &.{&buffer}));
    try batch.awaitConcurrent(io, util.ms(60_000));
    try expectEqual(1, batch.next().?.index);
    try expectError(error.Timeout, batch.awaitConcurrent(io, util.ms(5)));

    // Canceled
    const S = struct {
        fn f(o: Io.Operation) !void {
            _ = try io.operateTimeout(o, util.ms(60_000));
        }
    };
    var future = try io.concurrent(S.f, .{operation});
    try util.sleepMs(io, 5);
    try expectError(error.Canceled, future.cancel(io));

    // Without a thread
    const threaded = &@import("backend").runtime.threaded;
    threaded.concurrent_limit = .nothing;
    try expectEqual(-@as(i32, @backingInt(linux.E.NOMEM)), (try io.operate(operation)).device_io_control);
}

test "device control" {
    const pipe: Pair = try .pipe();
    defer pipe.close();
    pipe.write("12345");
    var n: c_int = 0;
    const operation: Io.Operation = .{ .device_io_control = .{
        .file = pipe.file(0),
        .code = linux.T.FIONREAD,
        .arg = &n,
    } };
    try expectEqual(0, (try io.operate(operation)).device_io_control);
    try expectEqual(5, n);
    var storage: [1]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);
    _ = batch.add(operation);
    try batch.awaitConcurrent(io, util.ms(60_000));
    try expectEqual(0, batch.next().?.result.device_io_control);
}
