//! What services meet besides plain TCP: local sockets, IPv6, connections that
//! break, full disks, large files.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const linux = std.os.linux;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectError = testing.expectError;
const io = @import("backend").io;
const util = @import("util.zig");

fn echo(stream: net.Stream) void {
    defer stream.close(io);
    var in: [256]u8 = undefined;
    var out: [256]u8 = undefined;
    var reader = stream.reader(io, &in);
    var writer = stream.writer(io, &out);
    _ = reader.interface.streamRemaining(&writer.interface) catch return;
    writer.interface.flush() catch return;
}

fn serve(server: *net.Server) Io.Cancelable!void {
    var group: Io.Group = .init;
    defer group.cancel(io);
    while (true) {
        const stream = server.accept(io) catch |err| switch (err) {
            error.Canceled => |e| return e,
            else => @panic("accept failed"),
        };
        group.concurrent(io, echo, .{stream}) catch unreachable;
    }
}

/// Sends random bytes and expects them back.
fn converse(stream: net.Stream, seed: u64) !void {
    const S = struct {
        fn send(s: net.Stream, sd: u64) !void {
            var prng: std.Random.DefaultPrng = .init(sd);
            var writer = s.writer(io, &.{});
            for (0..100) |_| {
                var bytes: [1234]u8 = undefined;
                prng.random().bytes(&bytes);
                try writer.interface.writeAll(&bytes);
            }
            try s.shutdown(io, .send);
        }
    };
    var sending = try io.concurrent(S.send, .{ stream, seed });
    defer sending.cancel(io) catch {};
    var prng: std.Random.DefaultPrng = .init(seed);
    var buffer: [777]u8 = undefined;
    var reader = stream.reader(io, &buffer);
    for (0..100) |_| {
        var expected: [1234]u8 = undefined;
        prng.random().bytes(&expected);
        var actual: [1234]u8 = undefined;
        try reader.interface.readSliceAll(&actual);
        try testing.expectEqualSlices(u8, &expected, &actual);
    }
    try expectError(error.EndOfStream, reader.interface.takeByte());
    try sending.await(io);
}

const UnixPath = struct {
    tmp: testing.TmpDir,
    buffer: [100]u8 = undefined,

    fn address(p: *UnixPath, name: []const u8) !net.UnixAddress {
        return .init(try std.mem.print(&p.buffer, ".zig-cache/tmp/{s}/{s}", .{ &p.tmp.sub_path, name }));
    }
};

test "a service on a local socket" {
    const S = struct {
        fn client(address: *const net.UnixAddress, seed: u64, correct: *u32) void {
            const stream = address.connect(io) catch |err| return std.debug.print("{t}\n", .{err});
            defer stream.close(io);
            converse(stream, seed) catch |err| return std.debug.print("{t}\n", .{err});
            util.increment(correct);
        }
    };
    var path: UnixPath = .{ .tmp = testing.tmpDir(.{}) };
    defer path.tmp.cleanup();
    const address = try path.address("socket");
    try expectError(error.FileNotFound, address.connect(io));
    var server = try address.listen(io, .{});
    defer server.deinit(io);
    var serving = try io.concurrent(serve, .{&server});
    defer serving.cancel(io) catch {};
    var correct: u32 = 0;
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..50) |i| try group.concurrent(io, S.client, .{ &address, i, &correct });
    try group.await(io);
    try expectEqual(50, correct);
}

test "a local socket without a listener" {
    var path: UnixPath = .{ .tmp = testing.tmpDir(.{}) };
    defer path.tmp.cleanup();
    const address = try path.address("socket");
    var server = try address.listen(io, .{});
    server.deinit(io);
    // The file outlives the server.
    try expectError(error.ConnectionRefused, address.connect(io));
    try path.tmp.dir.writeFile(io, .{ .sub_path = "plain", .data = "" });
    const plain = try path.address("plain");
    try expectError(error.ConnectionRefused, plain.connect(io));
    const below = try path.address("plain/socket");
    try expectError(error.NotDir, below.connect(io));
}

test "connecting to a local socket whose queue is full" {
    const S = struct {
        fn connect(address: *const net.UnixAddress, connected: *u32) !void {
            const stream = try address.connect(io);
            util.increment(connected);
            stream.close(io);
        }
    };
    var path: UnixPath = .{ .tmp = testing.tmpDir(.{}) };
    defer path.tmp.cleanup();
    const address = try path.address("socket");
    var server = try address.listen(io, .{ .kernel_backlog = 1 });
    defer server.deinit(io);
    var connected: u32 = 0;
    var futures: [8]Io.Future(@typeInfo(@TypeOf(S.connect)).@"fn".return_type.?) = undefined;
    for (&futures) |*future| future.* = try io.concurrent(S.connect, .{ &address, &connected });
    try util.sleepMs(io, 50);
    // They have to wait, not to fail.
    const early = @atomicLoad(u32, &connected, .monotonic);
    try expect(early < futures.len);
    for (0..futures.len) |_| {
        const stream = try server.accept(io);
        stream.close(io);
    }
    for (&futures) |*future| try future.await(io);

    for (&futures) |*future| future.* = try io.concurrent(S.connect, .{ &address, &connected });
    try util.sleepMs(io, 50);
    var canceled: u32 = 0;
    for (&futures) |*future| if (future.cancel(io)) |_| {} else |err| {
        try expectEqual(error.Canceled, err);
        canceled += 1;
    };
    try expect(canceled >= 1);
}

test "IPv6" {
    var server = try (net.IpAddress{ .ip6 = .loopback(0) }).listen(io, .{});
    defer server.deinit(io);
    var serving = try io.concurrent(serve, .{&server});
    defer serving.cancel(io) catch {};
    const stream = try server.socket.address.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    try expect(stream.socket.address.ip6.isLoopBack());
    try converse(stream, 6);

    const a = try (net.IpAddress{ .ip6 = .loopback(0) }).bind(io, .{ .mode = .dgram });
    defer a.close(io);
    const b = try (net.IpAddress{ .ip6 = .loopback(0) }).bind(io, .{ .mode = .dgram });
    defer b.close(io);
    try a.send(io, &b.address, "hello");
    var buffer: [10]u8 = undefined;
    const message = try b.receive(io, &buffer);
    try testing.expectEqualStrings("hello", message.data);
    try expect(message.from.eql(&a.address));
}

const Tcp = struct {
    server: net.Server,
    client: net.Stream,
    accepted: net.Stream,

    fn init() !Tcp {
        var server = try (net.IpAddress{ .ip4 = .loopback(0) }).listen(io, .{});
        errdefer server.deinit(io);
        const client = try server.socket.address.connect(io, .{ .mode = .stream });
        errdefer client.close(io);
        return .{ .server = server, .client = client, .accepted = try server.accept(io) };
    }
};

/// Closes with a reset instead of an orderly end.
fn reset(stream: net.Stream) !void {
    const linger: linux.linger = .{ .onoff = 1, .linger = 0 };
    if (linux.errno(linux.setsockopt(
        stream.socket.handle,
        linux.SOL.SOCKET,
        linux.SO.LINGER,
        @ptrCast(&linger),
        @sizeOf(linux.linger),
    )) != .SUCCESS) return error.Linger;
    stream.close(io);
}

fn readByte(stream: net.Stream) !void {
    var byte: [1]u8 = undefined;
    var vector: [1][]u8 = .{&byte};
    if (try stream.read(io, &vector) == 0) return error.EndOfStream;
}

/// Until it fails
fn flood(stream: net.Stream, sent: *std.atomic.Value(u64)) !void {
    const bytes: [10_000]u8 = @splat('x');
    var writer = stream.writer(io, &.{});
    while (true) {
        writer.interface.writeAll(&bytes) catch return writer.err.?;
        _ = sent.fetchAdd(bytes.len, .monotonic);
    }
}

test "a reset interrupts reading and writing" {
    for (0..20) |_| {
        var tcp: Tcp = try .init();
        defer tcp.server.deinit(io);
        defer tcp.client.close(io);
        var reading = try io.concurrent(readByte, .{tcp.client});
        try util.settle(io);
        try reset(tcp.accepted);
        try expectError(error.ConnectionResetByPeer, reading.await(io));
    }
    for (0..20) |_| {
        var tcp: Tcp = try .init();
        defer tcp.server.deinit(io);
        defer tcp.client.close(io);
        var sent: std.atomic.Value(u64) = .init(0);
        var writing = try io.concurrent(flood, .{ tcp.client, &sent });
        try util.settle(io);
        try reset(tcp.accepted);
        try expectError(error.ConnectionResetByPeer, writing.await(io));
        // Not the end of this process, as SIGPIPE would be.
        var writer = tcp.client.writer(io, &.{});
        try expectError(error.WriteFailed, writer.interface.writeAll("x"));
        try expectEqual(error.SocketUnconnected, writer.err.?);
    }
}

test "shutting down wakes a reader and a writer of the same connection" {
    var tcp: Tcp = try .init();
    defer tcp.server.deinit(io);
    defer tcp.client.close(io);
    defer tcp.accepted.close(io);
    var sent: std.atomic.Value(u64) = .init(0);
    var reading = try io.concurrent(readByte, .{tcp.client});
    var writing = try io.concurrent(flood, .{ tcp.client, &sent });
    try util.sleepMs(io, 50);
    try tcp.client.shutdown(io, .both);
    try expectError(error.EndOfStream, reading.await(io));
    try expectError(error.SocketUnconnected, writing.await(io));
}

test "a receiver that is too slow stops the sender" {
    var tcp: Tcp = try .init();
    defer tcp.server.deinit(io);
    defer tcp.client.close(io);
    defer tcp.accepted.close(io);
    var sent: std.atomic.Value(u64) = .init(0);
    var writing = try io.concurrent(flood, .{ tcp.client, &sent });
    // Until the buffers of the kernel are full
    var before: u64 = 0;
    while (true) {
        try util.sleepMs(io, 100);
        const now = sent.load(.monotonic);
        if (now == before and now != 0) break;
        before = now;
    }
    // Receiving lets it go on.
    var left: u64 = before;
    var buffer: [100_000]u8 = undefined;
    while (left != 0) {
        var vector: [1][]u8 = .{buffer[0..@min(left, buffer.len)]};
        const n = try tcp.accepted.read(io, &vector);
        try expect(n != 0 and std.mem.allEqual(u8, buffer[0..n], 'x'));
        left -= n;
    }
    while (sent.load(.monotonic) == before) try util.sleepMs(io, 1);
    try expectError(error.Canceled, writing.cancel(io));
    // The other side sees every byte up to there, and then the end.
    try tcp.client.shutdown(io, .send);
    var rest: u64 = 0;
    while (true) {
        var vector: [1][]u8 = .{&buffer};
        const n = try tcp.accepted.read(io, &vector);
        if (n == 0) break;
        rest += n;
    }
    // The last write may have been stopped halfway.
    const complete = sent.load(.monotonic) - before;
    try expect(rest >= complete and rest < complete + 10_000);
}

test "a pipe without a reader" {
    const pair: util.Pair = try .pipe();
    defer _ = linux.close(pair.fds[1]);
    _ = linux.close(pair.fds[0]);
    try expectError(error.BrokenPipe, pair.file(1).writeStreamingAll(io, "x"));
}

test "a batch of datagrams of which some have arrived" {
    const any: net.IpAddress = .{ .ip4 = .loopback(0) };
    var sockets: [3]net.Socket = undefined;
    for (&sockets) |*socket| socket.* = try any.bind(io, .{ .mode = .dgram });
    defer for (&sockets) |*socket| socket.close(io);
    for (0..sockets.len) |early| {
        var messages: [sockets.len]net.IncomingMessage = @splat(.init);
        var buffers: [sockets.len][10]u8 = undefined;
        var storage: [sockets.len]Io.Operation.Storage = undefined;
        var batch: Io.Batch = .init(&storage);
        defer batch.cancel(io);
        for (&sockets, 0..) |*socket, i| _ = batch.add(.{ .net_receive = .{
            .socket_handle = socket.handle,
            .message_buffer = messages[i..][0..1],
            .data_buffer = &buffers[i],
            .flags = .{},
        } });
        try sockets[0].send(io, &sockets[early].address, &.{@intCast(early)});
        var received: usize = 0;
        while (received < sockets.len) {
            try batch.awaitConcurrent(io, .none);
            while (batch.next()) |completion| {
                const failure, const count = completion.result.net_receive;
                try expectEqual(null, failure);
                try expectEqual(1, count);
                try testing.expectEqualSlices(u8, &.{@intCast(completion.index)}, messages[completion.index].data);
                if (received == 0) for (&sockets, 0..) |*socket, i| if (i != early)
                    try sockets[0].send(io, &socket.address, &.{@intCast(i)});
                received += 1;
            }
        }
    }
}

test "a full disk" {
    const file = try Io.Dir.openFileAbsolute(io, "/dev/full", .{ .mode = .read_write });
    defer file.close(io);
    try expectError(error.NoSpaceLeft, file.writeStreamingAll(io, "x"));
    try expectError(error.NoSpaceLeft, file.writePositionalAll(io, "x", 0));
    var buffer: [10]u8 = undefined;
    var writer = file.writer(io, &buffer);
    try writer.interface.writeAll("x");
    try expectError(error.WriteFailed, writer.interface.flush());
    try expectEqual(error.NoSpaceLeft, writer.err.?);
    var storage: [1]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);
    _ = batch.add(.{ .file_write_streaming = .{ .file = file, .data = &.{"x"} } });
    try batch.awaitConcurrent(io, .none);
    try expectError(error.NoSpaceLeft, batch.next().?.result.file_write_streaming);
}

test "a file that must not grow" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "f", .{ .read = true });
    defer file.close(io);
    // The signal would end the process.
    const ignore: linux.Sigaction = .{ .handler = .{ .handler = linux.SIG.IGN }, .mask = linux.sigemptyset(), .flags = 0 };
    if (linux.errno(linux.sigaction(.XFSZ, &ignore, null)) != .SUCCESS) return error.Sigaction;
    var old: linux.rlimit = undefined;
    if (linux.errno(linux.getrlimit(.FSIZE, &old)) != .SUCCESS) return error.Limit;
    if (linux.errno(linux.setrlimit(.FSIZE, &.{ .cur = 1000, .max = old.max })) != .SUCCESS) return error.Limit;
    defer _ = linux.setrlimit(.FSIZE, &old);
    const bytes: [1500]u8 = @splat('x');
    // As much as fits, then the error
    try expectEqual(1000, try file.writeStreaming(io, "", &.{&bytes}, 1));
    // The ring leaves the position where it was. If the runtime did too, this
    // would overwrite the beginning, and report success.
    try expectError(error.FileTooBig, file.writeStreaming(io, "", &.{&bytes}, 1));
    try expectError(error.FileTooBig, file.writePositionalAll(io, &bytes, 0));
    try expectEqual(1000, try file.length(io));
}

test "contents when a file reaches its limit" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const ignore: linux.Sigaction = .{ .handler = .{ .handler = linux.SIG.IGN }, .mask = linux.sigemptyset(), .flags = 0 };
    if (linux.errno(linux.sigaction(.XFSZ, &ignore, null)) != .SUCCESS) return error.Sigaction;
    var old: linux.rlimit = undefined;
    if (linux.errno(linux.getrlimit(.FSIZE, &old)) != .SUCCESS) return error.Limit;
    defer _ = linux.setrlimit(.FSIZE, &old);
    var bytes: [30_000]u8 = undefined;
    for (&bytes, 0..) |*byte, i| byte.* = @truncate(i *% 167 +% i / 256);
    for ([_]enum { streaming, batch, append }{ .streaming, .batch, .append }) |how| {
        const file = try tmp.dir.createFile(io, @tagName(how), .{ .read = true });
        defer file.close(io);
        if (how == .append) {
            const flags = linux.fcntl(file.handle, linux.F.GETFL, 0);
            if (linux.errno(linux.fcntl(file.handle, linux.F.SETFL, flags | @as(u32, @bitCast(linux.O{ .APPEND = true })))) != .SUCCESS)
                return error.Append;
        }
        var written: usize = 0;
        for ([_]u64{ 10_001, 20_002, bytes.len }) |limit| {
            if (linux.errno(linux.setrlimit(.FSIZE, &.{ .cur = limit, .max = old.max })) != .SUCCESS) return error.Limit;
            while (written < bytes.len) {
                // Across the limit, and with something behind it
                const data: []const []const u8 = &.{ bytes[written..][0..@min(700, bytes.len - written)], bytes[@min(bytes.len, written + 700)..] };
                const result = if (how == .batch) result: {
                    var storage: [1]Io.Operation.Storage = undefined;
                    var batch: Io.Batch = .init(&storage);
                    defer batch.cancel(io);
                    _ = batch.add(.{ .file_write_streaming = .{ .file = file, .data = data } });
                    try batch.awaitConcurrent(io, .none);
                    break :result batch.next().?.result.file_write_streaming;
                } else file.writeStreaming(io, "", data, 1);
                written += result catch |err| {
                    try expectEqual(error.FileTooBig, err);
                    break;
                };
            }
            // As if room was made in the meantime
            try expectEqual(limit, written);
        }
        const contents = try tmp.dir.readFileAlloc(io, @tagName(how), testing.allocator, .unlimited);
        defer testing.allocator.free(contents);
        try testing.expectEqualSlices(u8, &bytes, contents);
        try expectEqual(bytes.len, linux.lseek(file.handle, 0, linux.SEEK.CUR));
    }
}

test "beyond four gigabytes" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "f", .{ .read = true });
    defer file.close(io);
    // All but a few bytes are holes.
    const offsets = [_]u64{ (1 << 31) - 3, (1 << 32) - 3, (1 << 33) + 1, 1 << 40 };
    for (offsets, 0..) |offset, i| try file.writePositionalAll(io, &@as([6]u8, @splat(@intCast('a' + i))), offset);
    try expectEqual((1 << 40) + 6, try file.length(io));
    for (offsets, 0..) |offset, i| {
        var bytes: [8]u8 = undefined;
        const n = try file.readPositionalAll(io, &bytes, offset - 1);
        const letter: u8 = @intCast('a' + i);
        try expectEqual(@as(usize, if (i == 3) 7 else 8), n);
        try expectEqual(0, bytes[0]);
        try expect(std.mem.allEqual(u8, bytes[1..7], letter));
        if (n == 8) try expectEqual(0, bytes[7]);
    }
    var buffer: [100]u8 = undefined;
    var reader = file.reader(io, &buffer);
    try reader.seekTo((1 << 32) - 5);
    try testing.expectEqualStrings("\x00\x00bbbbbb\x00", try reader.interface.take(9));
}
