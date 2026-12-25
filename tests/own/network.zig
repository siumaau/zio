//! Sockets.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const linux = std.os.linux;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectError = testing.expectError;
const expectEqualStrings = testing.expectEqualStrings;
const io = @import("backend").io;
const util = @import("util.zig");

const loopback: net.IpAddress = .{ .ip4 = .loopback(0) };

test "many connections at once" {
    const S = struct {
        fn serve(server: *net.Server, group: *Io.Group) void {
            while (server.accept(io)) |stream| {
                group.concurrent(io, echo, .{stream}) catch unreachable;
            } else |_| {}
        }
        fn echo(stream: net.Stream) void {
            defer stream.close(io);
            var in: [256]u8 = undefined;
            var out: [256]u8 = undefined;
            var reader = stream.reader(io, &in);
            var writer = stream.writer(io, &out);
            _ = reader.interface.streamRemaining(&writer.interface) catch return;
            writer.interface.flush() catch return;
        }
        fn client(address: net.IpAddress, seed: u64, correct: *u32) !void {
            const stream = try address.connect(io, .{ .mode = .stream });
            defer stream.close(io);
            var sender = try io.concurrent(send, .{ stream, seed });
            defer sender.cancel(io) catch {};
            var prng: std.Random.DefaultPrng = .init(seed);
            var in: [1000]u8 = undefined;
            var reader = stream.reader(io, &in);
            for (0..50) |_| {
                var expected: [777]u8 = undefined;
                prng.random().bytes(&expected);
                var actual: [777]u8 = undefined;
                try reader.interface.readSliceAll(&actual);
                try testing.expectEqualSlices(u8, &expected, &actual);
            }
            try expectError(error.EndOfStream, reader.interface.takeByte());
            try sender.await(io);
            util.increment(correct);
        }
        fn send(stream: net.Stream, seed: u64) !void {
            var prng: std.Random.DefaultPrng = .init(seed);
            var out: [500]u8 = undefined;
            var writer = stream.writer(io, &out);
            for (0..50) |_| {
                var bytes: [777]u8 = undefined;
                prng.random().bytes(&bytes);
                try writer.interface.writeAll(&bytes);
            }
            try writer.interface.flush();
            try stream.shutdown(io, .send);
        }
        fn clientOrFail(address: net.IpAddress, seed: u64, correct: *u32) void {
            client(address, seed, correct) catch |err| std.debug.print("{t}\n", .{err});
        }
    };
    var server = try loopback.listen(io, .{ .kernel_backlog = 256 });
    defer server.deinit(io);
    var connections: Io.Group = .init;
    defer connections.cancel(io);
    var serving = try io.concurrent(S.serve, .{ &server, &connections });
    defer serving.cancel(io);
    var correct: u32 = 0;
    var clients: Io.Group = .init;
    defer clients.cancel(io);
    for (0..200) |i| try clients.concurrent(io, S.clientOrFail, .{ server.socket.address, i, &correct });
    try clients.await(io);
    try expectEqual(200, correct);
}

/// A listener whose queue is full, so that connecting to it does not end.
const Full = struct {
    server: net.Server,
    fillers: [2]linux.fd_t,

    fn init() !Full {
        var full: Full = .{ .server = try loopback.listen(io, .{ .kernel_backlog = 0 }), .fillers = undefined };
        const address: linux.sockaddr.in = .{
            .port = std.mem.nativeToBig(u16, full.server.socket.address.getPort()),
            .addr = std.mem.nativeToBig(u32, 0x7f000001),
        };
        for (&full.fillers) |*fd| {
            fd.* = @intCast(linux.socket(linux.AF.INET, linux.SOCK.STREAM | linux.SOCK.NONBLOCK, 0));
            _ = linux.connect(fd.*, &address, @sizeOf(linux.sockaddr.in));
        }
        try util.sleepMs(io, 5);
        return full;
    }

    fn deinit(full: *Full) void {
        for (full.fillers) |fd| _ = linux.close(fd);
        full.server.deinit(io);
    }
};

test "timeout of a connect" {
    var full: Full = try .init();
    defer full.deinit();
    const start = Io.Timestamp.now(io, .awake);
    try expectError(error.Timeout, full.server.socket.address.connect(io, .{
        .mode = .stream,
        .timeout = util.ms(30),
    }));
    const elapsed = util.elapsedMs(io, start);
    try expect(elapsed >= 30 and elapsed < 1000);
}

test "canceling a connect" {
    var full: Full = try .init();
    defer full.deinit();
    const S = struct {
        fn f(address: net.IpAddress) !void {
            const stream = try address.connect(io, .{ .mode = .stream });
            stream.close(io);
        }
    };
    var future = try io.concurrent(S.f, .{full.server.socket.address});
    try util.sleepMs(io, 5);
    try expectError(error.Canceled, future.cancel(io));
}

test "connecting to nobody" {
    // Bound, so that no one else gets the port, but not listening
    const closed = try loopback.bind(io, .{ .mode = .stream });
    defer closed.close(io);
    const address = closed.address;
    try expectError(error.ConnectionRefused, address.connect(io, .{ .mode = .stream }));
    try expectError(error.ConnectionRefused, address.connect(io, .{ .mode = .stream, .timeout = util.ms(60_000) }));
    const unix: net.UnixAddress = try .init("\x00zio test, nobody listens here");
    try expectError(error.ConnectionRefused, unix.connect(io));
}

test "accept in several tasks" {
    const S = struct {
        fn f(server: *net.Server, accepted: *u32) void {
            const stream = server.accept(io) catch return;
            stream.close(io);
            util.increment(accepted);
        }
    };
    var server = try loopback.listen(io, .{});
    defer server.deinit(io);
    var accepted: u32 = 0;
    var group: Io.Group = .init;
    for (0..8) |_| try group.concurrent(io, S.f, .{ &server, &accepted });
    for (0..5) |_| {
        const stream = try server.socket.address.connect(io, .{ .mode = .stream });
        stream.close(io);
    }
    while (accepted < 5) try util.sleepMs(io, 1);
    group.cancel(io);
    try expectEqual(5, accepted);
}

test "receiving several datagrams at once" {
    const receiver = try loopback.bind(io, .{ .mode = .dgram });
    defer receiver.close(io);
    const sender = try loopback.bind(io, .{ .mode = .dgram });
    defer sender.close(io);
    const texts = [_][]const u8{ "one", "", "three", "a longer one" };
    var outgoing: [texts.len]net.OutgoingMessage = undefined;
    for (&outgoing, texts) |*m, text| m.* = .{
        .address = &receiver.address,
        .data_ptr = text.ptr,
        .data_len = text.len,
    };
    {
        const err, const count = sender.sendManyTimeout(io, &outgoing, .{}, .none);
        try expectEqual(null, err);
        try expectEqual(texts.len, count);
    }
    var incoming: [10]net.IncomingMessage = @splat(.init);
    var buffer: [12]u8 = undefined;
    {
        // The last one does not fit and stays.
        const err, const count = receiver.receiveManyTimeout(io, &incoming, &buffer, .{}, .none);
        try expectEqual(null, err);
        try expectEqual(3, count);
        for (incoming[0..count], texts[0..count]) |m, text| {
            try expectEqualStrings(text, m.data);
            try expect(!m.flags.trunc);
            try expect(m.from.eql(&sender.address));
        }
    }
    const last = try receiver.receive(io, &buffer);
    try expectEqualStrings(texts[3], last.data);
    // One that never fits is cut.
    try sender.send(io, &receiver.address, "way too long for the buffer");
    const cut = try receiver.receiveTimeout(io, &buffer, util.ms(60_000));
    try expectEqualStrings("way too long", cut.data);
    try expect(cut.flags.trunc);
    try expectError(error.Timeout, receiver.receiveTimeout(io, &buffer, util.ms(5)));
}

test "sending is stopped halfway" {
    // A peer that does not read makes the sender wait.
    var server = try loopback.listen(io, .{});
    defer server.deinit(io);
    const address = server.socket.address;
    const S = struct {
        const bytes: [64 * 1024]u8 = @splat(0);

        fn f(to: *const net.IpAddress, timeout: Io.Timeout) !struct { usize, bool } {
            const stream = try to.connect(io, .{ .mode = .stream });
            defer stream.close(io);
            var messages: [1000]net.OutgoingMessage = undefined;
            for (&messages) |*m| m.* = .{ .address = to, .data_ptr = &bytes, .data_len = bytes.len };
            const err, const count = stream.socket.sendManyTimeout(io, &messages, .{}, timeout);
            // What was sent is reported first.
            try expectEqual(null, err);
            return .{ count, if (io.checkCancel()) |_| false else |_| true };
        }
    };
    {
        const count, const canceled = try S.f(&address, util.ms(20));
        try expect(count > 0 and count < 1000 and !canceled);
    }
    {
        var future = try io.concurrent(S.f, .{ &address, .none });
        try util.sleepMs(io, 20);
        const count, const canceled = try future.cancel(io);
        try expect(count > 0 and count < 1000 and canceled);
    }
}

test "a closed connection" {
    const pair: util.Pair = try .socket(linux.SOCK.STREAM);
    _ = linux.close(pair.fds[1]);
    defer _ = linux.close(pair.fds[0]);
    const result = try io.operate(.{ .net_write = .{ .socket_handle = pair.fds[0], .data = &.{"x"} } });
    try expectError(error.SocketUnconnected, result.net_write);
    var buffer: [1]u8 = undefined;
    var data = [_][]u8{&buffer};
    const end = try io.operate(.{ .net_read = .{ .socket_handle = pair.fds[0], .data = &data } });
    try expectEqual(0, (try end.net_read).data_len);
}

/// Sends one byte with a descriptor attached.
fn sendDescriptor(socket: linux.fd_t, fd: linux.fd_t) !void {
    var control: [net.cmsg.space(@sizeOf(linux.fd_t))]u8 align(net.cmsg_align) = @splat(0);
    const header: *linux.cmsghdr = @ptrCast(&control);
    header.* = .{
        .len = net.cmsg.len(@sizeOf(linux.fd_t)),
        .level = linux.SOL.SOCKET,
        .type = linux.SCM.RIGHTS,
    };
    @memcpy(net.cmsg.data(header), std.mem.asBytes(&fd));
    const result = try io.operate(.{ .net_write = .{
        .socket_handle = socket,
        .data = &.{"x"},
        .control = &control,
    } });
    try expectEqual(1, try result.net_write);
}

test "descriptors received by a batch" {
    var pairs: [2]util.Pair = undefined;
    for (&pairs) |*p| p.* = try .socket(linux.SOCK.STREAM);
    defer for (pairs) |p| p.close();
    var buffers: [2][1]u8 = undefined;
    var data: [2][1][]u8 = undefined;
    // The second one has no room for the descriptor, which must not leak.
    var room: [64]u8 align(net.cmsg_align) = undefined;
    const controls = [2][]u8{ &room, room[0..0] };
    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);
    for (pairs, &buffers, &data, controls) |p, *buffer, *d, control| {
        d[0] = buffer;
        try sendDescriptor(p.fds[1], p.fds[1]);
        _ = batch.add(.{ .net_read = .{ .socket_handle = p.fds[0], .data = d, .control = control } });
    }
    var seen: u32 = 0;
    while (seen < 2) {
        try batch.awaitConcurrent(io, util.ms(60_000));
        while (batch.next()) |c| : (seen += 1) {
            const result = try c.result.net_read;
            try expectEqual(1, result.data_len);
            try expectEqual(c.index == 1, result.control_truncated);
            if (c.index == 1) continue;
            var it: net.cmsg.Iterator = .{ .control = room[0..result.control_len] };
            const message = it.next().?;
            _ = linux.close(std.mem.bytesToValue(linux.fd_t, message.data[0..@sizeOf(linux.fd_t)]));
            try expectEqual(null, it.next());
        }
    }
}

test "connecting with a timeout on another thread" {
    const S = struct {
        fn run(result: *anyerror!void, full: net.IpAddress, open: net.IpAddress, closed: net.IpAddress) void {
            result.* = f(full, open, closed);
        }
        fn f(full: net.IpAddress, open: net.IpAddress, closed: net.IpAddress) !void {
            const start = Io.Timestamp.now(io, .awake);
            try expectError(error.Timeout, full.connect(io, .{ .mode = .stream, .timeout = util.ms(30) }));
            const elapsed = util.elapsedMs(io, start);
            try expect(elapsed >= 30 and elapsed < 1000);
            try expectError(error.ConnectionRefused, closed.connect(io, .{ .mode = .stream, .timeout = util.ms(60_000) }));
            const stream = try open.connect(io, .{ .mode = .stream, .timeout = util.ms(60_000) });
            defer stream.close(io);
            var writer = stream.writer(io, &.{});
            try writer.interface.writeAll("hello");
        }
    };
    var full: Full = try .init();
    defer full.deinit();
    // Bound, so that no one else gets the port, but not listening
    const closed = try loopback.bind(io, .{ .mode = .stream });
    defer closed.close(io);
    var open = try loopback.listen(io, .{});
    defer open.deinit(io);
    var result: anyerror!void = undefined;
    const thread = try std.Thread.spawn(.{}, S.run, .{
        &result, full.server.socket.address, open.socket.address, closed.address,
    });
    thread.join();
    try result;
    const stream = try open.accept(io);
    defer stream.close(io);
    var buffer: [5]u8 = undefined;
    var reader = stream.reader(io, &buffer);
    try expectEqualStrings("hello", try reader.interface.take(5));
}

test "a batch of datagrams on another thread" {
    const S = struct {
        fn run(result: *anyerror!void, batch: *Io.Batch, a: net.Socket, b: net.Socket) void {
            result.* = f(batch, a, b);
        }
        fn f(batch: *Io.Batch, a: net.Socket, b: net.Socket) !void {
            // Both the message and the room to send are there at once.
            try a.send(io, &b.address, "one");
            for (0..3) |_| {
                var incoming: [1]net.IncomingMessage = .{.init};
                var buffer: [8]u8 = undefined;
                var outgoing: [1]net.OutgoingMessage = .{.{ .address = &b.address, .data_ptr = "two", .data_len = 3 }};
                batch.addAt(0, .{ .net_receive = .{
                    .socket_handle = b.handle,
                    .message_buffer = &incoming,
                    .data_buffer = &buffer,
                    .flags = .{},
                } });
                batch.addAt(1, .{ .net_send = .{ .socket_handle = a.handle, .messages = &outgoing, .flags = .{} } });
                var done: u32 = 0;
                while (done < 2) {
                    try batch.awaitConcurrent(io, util.ms(60_000));
                    while (batch.next()) |c| : (done += 1) switch (c.result) {
                        .net_receive => |r| try expectEqual(1, r[1]),
                        .net_send => |r| try expectEqual(1, r[1]),
                        else => unreachable,
                    };
                }
            }
        }
    };
    const a = try loopback.bind(io, .{ .mode = .dgram });
    defer a.close(io);
    const b = try loopback.bind(io, .{ .mode = .dgram });
    defer b.close(io);
    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);
    var result: anyerror!void = undefined;
    const thread = try std.Thread.spawn(.{}, S.run, .{ &result, &batch, a, b });
    thread.join();
    try result;
    try S.f(&batch, a, b); // goes on here
}

test "names of interfaces" {
    const name: net.Interface.Name = try .fromSlice("lo");
    const interface = try name.resolve(io);
    const again = try interface.name(io);
    try expectEqualStrings("lo", again.toSlice());
    try expectError(error.InterfaceNotFound, (net.Interface{ .index = 0x7ffffff0 }).name(io));
}

test "a lookup that is canceled before it starts closes the queue" {
    var buffer: [4]net.HostName.LookupResult = undefined;
    var results: Io.Queue(net.HostName.LookupResult) = .init(&buffer);
    var lookup = try io.concurrent(net.HostName.lookup, .{
        try net.HostName.init("localhost"), io, &results, .{ .port = 80 },
    });
    if (lookup.cancel(io)) |_| {
        // Another worker can be faster.
        try std.testing.expect(@import("backend").workers != 1);
        while (results.getOne(io)) |_| {} else |err| try expectEqual(error.Closed, err);
    } else |err| {
        try expectEqual(error.Canceled, err);
        try expectError(error.Closed, results.getOne(io));
    }
}

test "names of this host" {
    const S = struct {
        fn count(name: []const u8) !u32 {
            var buffer: [32]net.HostName.LookupResult = undefined;
            var results: Io.Queue(net.HostName.LookupResult) = .init(&buffer);
            var lookup = io.async(net.HostName.lookup, .{ try net.HostName.init(name), io, &results, .{ .port = 80 } });
            defer lookup.cancel(io) catch {};
            var n: u32 = 0;
            while (results.getOne(io)) |r| switch (r) {
                .address => |a| {
                    try expectEqual(80, a.getPort());
                    n += 1;
                },
                .canonical_name => {},
            } else |err| switch (err) {
                error.Closed => {},
                error.Canceled => |e| return e,
            }
            try lookup.await(io);
            return n;
        }
    };
    try expect(try S.count("localhost") > 0);
    try expect(try S.count("127.0.0.1") > 0);
}
