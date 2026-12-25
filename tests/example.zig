//! Runs `examples/http.zig` as a process of its own and talks to it, as its users
//! and an operator would.
//!
//! usage: example SERVER
const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (std.mem.eql(u8, args[1], "--without-ring")) {
        try forbidRing();
        return std.process.replace(init.io, .{ .argv = @ptrCast(args[2..]) });
    }
    const io = init.io;
    const variants = [_][]const []const u8{
        &.{ args[1], "--io=zio" },
        &.{ args[1], "--io=zio", "--workers=4" },
        &.{ args[1], "--io=threaded" },
        // Has to notice by itself
        &.{ args[0], "--without-ring", args[1] },
    };
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (variants) |variant| {
        inline for (.{ answers, limits, connections, orderlyEnd, forcedEnd, silentEnd }) |check| {
            try group.concurrent(io, report, .{ io, variant, check });
        }
    }
    // Not at the first failure, since the servers have to end.
    try group.await(io);
    if (failed.load(.monotonic)) std.process.exit(1);

    // Without a way out it must say so.
    var child = try std.process.spawn(io, .{
        .argv = &.{ args[0], "--without-ring", args[1], "--io=zio" },
        .stderr = .ignore,
    });
    if ((try child.wait(io)).success()) return error.RanWithoutRing;
    std.debug.print("the example works\n", .{});
}

fn report(io: Io, variant: []const []const u8, check: *const fn (Io, []const []const u8) anyerror!void) void {
    check(io, variant) catch |err| {
        for (variant) |argument| std.debug.print("{s} ", .{argument});
        std.debug.print("failed: {t}\n", .{err});
        if (@errorReturnTrace()) |trace| std.debug.dumpErrorReturnTrace(trace);
        failed.store(true, .monotonic);
    };
}

var failed: std.atomic.Value(bool) = .init(false);

fn forbidRing() !void {
    const Instruction = extern struct { code: u16, jt: u8 = 0, jf: u8 = 0, k: u32 };
    const filter = [_]Instruction{
        .{ .code = 0x20, .k = 0 }, // load the number
        .{ .code = 0x15, .jf = 1, .k = @intCast(@backingInt(linux.SYS.io_uring_setup)) },
        .{ .code = 0x06, .k = 0x00050000 | @as(u32, @backingInt(linux.E.PERM)) },
        .{ .code = 0x06, .k = 0x7fff0000 },
    };
    const program: extern struct { len: u16, filter: [*]const Instruction } = .{ .len = filter.len, .filter = &filter };
    if (linux.errno(linux.prctl(@backingInt(linux.PR.SET_NO_NEW_PRIVS), 1, 0, 0, 0)) != .SUCCESS) return error.Prctl;
    if (linux.errno(linux.seccomp(1, 0, &program)) != .SUCCESS) return error.Seccomp;
}

const Server = struct {
    io: Io,
    child: std.process.Child,
    address: Io.net.IpAddress,

    fn start(io: Io, variant: []const []const u8, options: []const []const u8) !Server {
        var argv: [16][]const u8 = undefined;
        @memcpy(argv[0..variant.len], variant);
        argv[variant.len] = "--port=0";
        @memcpy(argv[variant.len + 1 ..][0..options.len], options);
        var child = try std.process.spawn(io, .{
            .argv = argv[0 .. variant.len + 1 + options.len],
            .stderr = .pipe,
        });
        errdefer child.kill(io);
        // The pipe stays open, and has room for the few lines that follow.
        var buffer: [1000]u8 = undefined;
        var reader = child.stderr.?.reader(io, &buffer);
        while (true) {
            const line = try reader.interface.takeDelimiterExclusive('\n');
            reader.interface.toss(1);
            const at = std.mem.find(u8, line, "listening on ") orelse continue;
            const text = line[at + "listening on ".len ..];
            const colon = std.mem.findScalarLast(u8, text, ':').?;
            return .{ .io = io, .child = child, .address = try .parse(text[0..colon], try std.fmt.parseInt(u16, text[colon + 1 ..], 10)) };
        }
    }

    fn terminate(s: *Server) !void {
        try std.posix.kill(s.child.id.?, .TERM);
    }

    fn expectEnd(s: *Server) !void {
        if (!(try s.child.wait(s.io)).success()) return error.BadEnd;
    }

    fn stop(s: *Server) !void {
        try s.terminate();
        try s.expectEnd();
    }
};

/// Every wait has a limit.
const Client = struct {
    io: Io,
    stream: Io.net.Stream,
    buffer: [1 << 18]u8 = undefined,
    len: usize = 0,

    fn connect(s: *const Server) !Client {
        return .{ .io = s.io, .stream = try s.address.connect(s.io, .{ .mode = .stream }) };
    }

    fn close(c: *Client) void {
        c.stream.close(c.io);
    }

    fn send(c: *Client, bytes: []const u8) !void {
        var writer = c.stream.writer(c.io, &.{});
        try writer.interface.writeAll(bytes);
    }

    /// Returns false at the end of the stream.
    fn receive(c: *Client) !bool {
        var data: [1][]u8 = .{c.buffer[c.len..]};
        const n = (try (try c.io.operateTimeout(.{ .net_read = .{
            .socket_handle = c.stream.socket.handle,
            .data = &data,
        } }, .{ .duration = .{ .raw = .fromSeconds(30), .clock = .awake } })).net_read).data_len;
        c.len += n;
        return n != 0;
    }

    /// Takes one answer from the stream.
    fn expect(c: *Client, status: []const u8, body: []const u8) !void {
        return c.expectAnswer(status, body.len, body);
    }

    fn expectAnswer(c: *Client, status: []const u8, announced: usize, body: []const u8) !void {
        const head_len = while (true) {
            if (std.mem.find(u8, c.buffer[0..c.len], "\r\n\r\n")) |i| break i + 4;
            if (!try c.receive()) return error.NoAnswer;
        };
        const head = c.buffer[0..head_len];
        errdefer std.debug.print("got: {s}\n", .{c.buffer[0..@min(c.len, 300)]});
        if (!std.mem.startsWith(u8, head[9..], status)) return error.WrongStatus;
        var buffer: [50]u8 = undefined;
        const length = try std.fmt.bufPrint(&buffer, "\r\ncontent-length: {d}\r\n", .{announced});
        if (std.mem.find(u8, head, length) == null) return error.WrongLength;
        while (c.len < head_len + body.len) if (!try c.receive()) return error.Truncated;
        if (!std.mem.eql(u8, c.buffer[head_len..][0..body.len], body)) return error.WrongBody;
        const rest = c.buffer[head_len + body.len .. c.len];
        @memmove(c.buffer[0..rest.len], rest);
        c.len = rest.len;
    }

    fn expectEnd(c: *Client) !void {
        while (try c.receive()) {}
        if (c.len != 0) return error.Unexpected;
    }
};

fn milliseconds(io: Io, start: Io.Timestamp) i64 {
    return start.untilNow(io, .awake).toMilliseconds();
}

/// `Io.Threaded` cuts off fractions of a millisecond, and so it is early.
fn expectPassed(io: Io, start: Io.Timestamp, least: i64) !void {
    const passed = milliseconds(io, start);
    if (passed >= least - 1) return;
    std.debug.print("{d} ms instead of {d}\n", .{ passed, least });
    return error.TooEarly;
}

const get = "GET / HTTP/1.1\r\nhost: x\r\n\r\n";

fn answers(io: Io, variant: []const []const u8) !void {
    var server: Server = try .start(io, variant, &.{"--body=100000"});
    errdefer server.child.kill(io);
    {
        // All on one connection
        var c: Client = try .connect(&server);
        defer c.close();
        try c.send(get);
        try c.expect("200", "hello\n");
        try c.send(get ++ get ++ "HEAD /?a=b HTTP/1.1\r\nhost: x\r\n\r\n" ++ get);
        try c.expect("200", "hello\n");
        try c.expect("200", "hello\n");
        try c.expectAnswer("200", 6, "");
        try c.expect("200", "hello\n");
        const large: [100_000]u8 = @splat('y');
        try c.send("POST /echo HTTP/1.1\r\ncontent-length: 100000\r\n\r\n" ++ large);
        try c.expect("200", &large);
        try c.send("POST /echo HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n");
        try c.expect("200", "abcde");
        try c.send("POST /echo HTTP/1.1\r\nexpect: 100-Continue\r\ncontent-length: 2\r\n\r\n");
        const interim = "HTTP/1.1 100 Continue\r\n\r\n";
        while (c.len < interim.len) if (!try c.receive()) return error.NoAnswer;
        if (!std.mem.eql(u8, c.buffer[0..c.len], interim)) return error.WrongAnswer;
        c.len = 0;
        try c.send("ok");
        try c.expect("200", "ok");
        try c.send("GET / HTTP/1.1\r\nconnection: close\r\n\r\n");
        try c.expect("200", "hello\n");
        try c.expectEnd();
    }
    // These end the connection, and the answer arrives although the server does not
    // read everything.
    const rest: [150_000]u8 = @splat('z');
    inline for (.{
        .{ "404", "GET /nothing HTTP/1.1\r\n\r\n" },
        .{ "405", "POST / HTTP/1.1\r\ncontent-length: 1\r\n\r\nx" },
        .{ "400", "this is not HTTP\r\n\r\n" },
        .{ "417", "POST /echo HTTP/1.1\r\nexpect: money\r\ncontent-length: 2\r\n\r\n" },
        .{ "413", "POST /echo HTTP/1.1\r\nexpect: 100-continue\r\ncontent-length: 100001\r\n\r\n" },
        .{ "413", "POST /echo HTTP/1.1\r\ncontent-length: 150000\r\n\r\n" ++ rest },
        .{ "413", "POST /echo HTTP/1.1\r\ntransfer-encoding: chunked\r\n\r\n249f0\r\n" ++ rest ++ "\r\n0\r\n\r\n" },
        .{ "431", "GET / HTTP/1.1\r\nx: " ++ rest[0..9000] ++ "\r\n\r\n" },
    }) |case| {
        errdefer std.debug.print("{s} was expected\n", .{case[0]});
        var c: Client = try .connect(&server);
        defer c.close();
        try c.send(case[1]);
        try c.expect(case[0], "");
        try c.stream.shutdown(io, .send);
        try c.expectEnd();
    }
    try server.stop();
}

/// Clients that take too long are cut off, each at its own limit.
fn limits(io: Io, variant: []const []const u8) !void {
    inline for (.{
        .{ "", &.{ "--idle=300", "--head=60000", "--request=60000" } },
        .{ "GET / HT", &.{ "--idle=60000", "--head=300", "--request=60000" } },
        .{ "POST /echo HTTP/1.1\r\ncontent-length: 5\r\n\r\nab", &.{ "--idle=60000", "--head=60000", "--request=300" } },
    }) |case| {
        var server: Server = try .start(io, variant, case[1]);
        errdefer server.child.kill(io);
        const start = Io.Timestamp.now(io, .awake);
        var c: Client = try .connect(&server);
        defer c.close();
        try c.send(case[0]);
        try c.expectEnd();
        try expectPassed(io, start, 300);
        // Others are not affected.
        var other: Client = try .connect(&server);
        defer other.close();
        try other.send(get);
        try other.expect("200", "hello\n");
        try server.stop();
    }
}

/// More connections than allowed wait until others end.
fn connections(io: Io, variant: []const []const u8) !void {
    var server: Server = try .start(io, variant, &.{ "--connections=3", "--idle=400" });
    errdefer server.child.kill(io);
    const start = Io.Timestamp.now(io, .awake);
    var idle: [3]Io.net.Stream = undefined;
    for (&idle) |*stream| stream.* = try server.address.connect(io, .{ .mode = .stream });
    defer for (&idle) |stream| stream.close(io);
    var c: Client = try .connect(&server);
    defer c.close();
    try c.send(get);
    try c.expect("200", "hello\n");
    try expectPassed(io, start, 400);
    try server.stop();
}

/// Requests that are being answered end well.
fn orderlyEnd(io: Io, variant: []const []const u8) !void {
    var server: Server = try .start(io, variant, &.{ "--idle=60000", "--grace=60000", "--request=60000" });
    errdefer server.child.kill(io);
    const start = Io.Timestamp.now(io, .awake);
    var idle: Client = try .connect(&server);
    defer idle.close();
    try idle.send(get);
    try idle.expect("200", "hello\n");
    var busy: Client = try .connect(&server);
    defer busy.close();
    try busy.send("POST /echo HTTP/1.1\r\nexpect: 100-continue\r\ncontent-length: 4\r\n\r\n");
    while (busy.len < "HTTP/1.1 100 Continue\r\n\r\n".len) if (!try busy.receive()) return error.NoAnswer;
    busy.len = 0;
    try busy.send("ab");

    try server.terminate();
    try idle.expectEnd();
    // By now nobody listens anymore.
    if (Client.connect(&server)) |c| {
        c.stream.close(io);
        return error.StillListening;
    } else |err| if (err != error.ConnectionRefused) return err;
    try busy.send("cd");
    try busy.expect("200", "abcd");
    try busy.stream.shutdown(io, .send);
    try busy.expectEnd();
    try server.expectEnd();
    if (milliseconds(io, start) > 30_000) return error.TooLate;
}

/// Those that do not end are cut off.
fn forcedEnd(io: Io, variant: []const []const u8) !void {
    var server: Server = try .start(io, variant, &.{"--grace=300"});
    errdefer server.child.kill(io);
    var busy: Client = try .connect(&server);
    defer busy.close();
    try busy.send("POST /echo HTTP/1.1\r\nexpect: 100-continue\r\ncontent-length: 4\r\n\r\n");
    while (busy.len < "HTTP/1.1 100 Continue\r\n\r\n".len) if (!try busy.receive()) return error.NoAnswer;
    busy.len = 0;
    const start = Io.Timestamp.now(io, .awake);
    try server.terminate();
    try busy.expectEnd();
    try expectPassed(io, start, 300);
    try server.expectEnd();
}

fn silentEnd(io: Io, variant: []const []const u8) !void {
    var server: Server = try .start(io, variant, &.{});
    errdefer server.child.kill(io);
    try server.stop();
}
