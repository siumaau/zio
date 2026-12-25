//! An HTTP service and its clients, good and bad, for as long as one likes.
//!
//!     zig build soak -Doptimize=safe -- --seconds=60 --clients=64
//!
//! Server and clients are ordinary programs written against `std.Io` and
//! `std.http`, in one runtime. Time is divided into rounds. In each one, clients
//! pick requests at random, and check every byte of the answers. Others stall,
//! hang up, send garbage or are canceled halfway. Rounds differ in their length and
//! the number of clients, and in every other one the server is shut down while
//! everything is going on.
//!
//! After each round no task and no descriptor may be left, and in the end no
//! memory. It must not grow either. A request that must work and does not, a
//! cancel request that takes too long, or no progress at all end the program
//! with an error.
const std = @import("std");
const Io = std.Io;
const http = std.http;
const linux = std.os.linux;
const assert = std.debug.assert;
const zio = @import("zio");

const Options = struct {
    seconds: u32 = 10,
    /// The most milliseconds that a round takes, apart from its end.
    round: u32 = 1_000,
    clients: u32 = 64,
    workers: u32 = 1,
    seed: u64 = 1,
    /// Milliseconds that the server waits for the head of a request.
    patience: u32 = 1_000,
    /// Seconds without any progress until the program gives up.
    hang: u32 = 30,
    /// Seconds between reports.
    report: u32 = 10,
    io: enum { zio, threaded } = .zio,
};
var options: Options = .{};

pub fn main(init: std.process.Init) !void {
    for ((try init.minimal.args.toSlice(init.arena.allocator()))[1..]) |argument| try parse(argument);
    var safe: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{});
    const gpa = safe.allocator();
    const watchdog = try std.Thread.spawn(.{}, Watchdog.run, .{init.io});
    switch (options.io) {
        .zio => {
            var runtime: zio.Runtime = undefined;
            try runtime.init(gpa, .{ .environ = init.minimal.environ, .workers = options.workers });
            defer runtime.deinit();
            try soak(gpa, runtime.io(), init.io, &runtime);
        },
        .threaded => {
            var threaded: Io.Threaded = .init(gpa, .{ .environ = init.minimal.environ });
            defer threaded.deinit();
            try soak(gpa, threaded.io(), init.io, null);
        },
    }
    Watchdog.stop.set(init.io);
    watchdog.join();
    const leaks = safe.deinit();
    if (leaks != 0) fail("{d} allocations leaked", .{leaks});
    std.debug.print("passed\n", .{});
}

fn parse(argument: []const u8) !void {
    inline for (@typeInfo(Options).@"struct".field_names) |name| {
        const prefix = "--" ++ name ++ "=";
        if (std.mem.startsWith(u8, argument, prefix)) {
            const text = argument[prefix.len..];
            const T = @FieldType(Options, name);
            @field(options, name) = switch (@typeInfo(T)) {
                .int => try std.fmt.parseInt(T, text, 10),
                else => std.meta.stringToEnum(T, text) orelse return error.InvalidArgument,
            };
            return;
        }
    }
    std.debug.print("unknown argument: {s}\n", .{argument});
    return error.InvalidArgument;
}

fn fail(comptime format: []const u8, arguments: anytype) noreturn {
    std.debug.print("FAILED: " ++ format ++ "\n", arguments);
    stats.print();
    std.process.exit(1);
}

// Rounds

/// `other` works without the runtime under test.
fn soak(gpa: std.mem.Allocator, io: Io, other: Io, runtime: ?*zio.Runtime) !void {
    const start = Io.Timestamp.now(other, .awake);
    var reported = start;
    var descriptors: ?usize = null;
    var early_memory: usize = 0;
    var number: u32 = 0;
    while (true) : (number += 1) {
        const abrupt = number % 2 == 1;
        try round(gpa, io, number, abrupt);
        if (runtime) |rt| {
            const live = rt.live.load(.acquire);
            if (live != 0) fail("{d} tasks left after round {d}", .{ live, number });
        }
        const open = try countDescriptors(other);
        // The first round may open some that stay.
        if (descriptors) |expected| {
            if (open != expected) fail("{d} descriptors after round {d} instead of {d}", .{ open, number, expected });
        } else descriptors = open;
        const memory = try residentMemory(other);
        // Until then, caches fill up.
        const elapsed = start.untilNow(other, .awake).toSeconds();
        if (elapsed * 4 < options.seconds) early_memory = @max(early_memory, memory);
        const last = elapsed >= options.seconds;
        if (last or reported.untilNow(other, .awake).toSeconds() >= options.report) {
            reported = Io.Timestamp.now(other, .awake);
            std.debug.print("{d} s, {d} rounds, {d} MiB, {d} descriptors\n", .{ elapsed, number + 1, memory >> 20, open });
            stats.print();
        }
        if (early_memory != 0 and memory > early_memory * 3 / 2 + (64 << 20))
            fail("memory grew from {d} to {d} MiB", .{ early_memory >> 20, memory >> 20 });
        if (last) break;
    }
    stats.checkComplete(start.untilNow(other, .awake).toSeconds());
}

fn round(gpa: std.mem.Allocator, io: Io, number: u32, abrupt: bool) !void {
    const loopback: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var server: Server = .{
        .gpa = gpa,
        .io = io,
        .listener = try loopback.listen(io, .{ .kernel_backlog = 1024 }),
        .file = try Io.Dir.cwd().openFile(io, "/proc/self/exe", .{}),
    };
    defer server.file.close(io);
    defer server.listener.deinit(io);

    var closing: std.atomic.Value(bool) = .init(false);
    var ending: std.atomic.Value(bool) = .init(false);
    var client: http.Client = .{ .allocator = gpa, .io = io };
    defer client.deinit();
    var clients: Io.Group = .init;
    defer clients.cancel(io);
    var serving = try io.concurrent(Server.run, .{&server});
    defer serving.cancel(io);
    // Busy and quiet times. In quiet ones nothing covers up for a lost wake-up.
    var prng: std.Random.DefaultPrng = .init(options.seed +% number);
    const random = prng.random();
    const count = if (random.uintLessThan(u32, 3) == 0)
        random.intRangeAtMost(u32, 1, 3)
    else
        random.intRangeAtMost(u32, 1, options.clients);
    for (0..count) |i| {
        try clients.concurrent(io, Client.run, .{Client{
            .gpa = gpa,
            .io = io,
            .http = &client,
            .address = server.listener.socket.address,
            .server = &server,
            .closing = &closing,
            .ending = &ending,
            .prng = .init(options.seed +% (@as(u64, number) << 32) +% i),
        }});
    }
    try io.sleep(.fromMilliseconds(random.intRangeAtMost(u32, 1, options.round) >> random.uintLessThan(u5, 6)), .awake);
    if (abrupt) {
        closing.store(true, .seq_cst);
        const start = Io.Timestamp.now(io, .awake);
        serving.cancel(io);
        clients.cancel(io);
        checkCancelTime(io, start, "shutting down");
    } else {
        ending.store(true, .seq_cst);
        try clients.await(io);
    }
}

/// How long a cancel request may take, in milliseconds. It includes that other
/// programs keep the processors busy.
const cancel_limit = 10_000;

fn checkCancelTime(io: Io, start: Io.Timestamp, what: []const u8) void {
    const took = start.untilNow(io, .awake).toMilliseconds();
    stats.cancel_max.store(@max(stats.cancel_max.load(.monotonic), @as(u64, @intCast(took))), .monotonic);
    if (took > cancel_limit) fail("{s} took {d} ms", .{ what, took });
}

// The service

const Server = struct {
    gpa: std.mem.Allocator,
    io: Io,
    listener: Io.net.Server,
    file: Io.File,

    fn run(s: *Server) void {
        var connections: Io.Group = .init;
        defer connections.cancel(s.io);
        while (true) {
            const stream = s.listener.accept(s.io) catch |err| switch (err) {
                error.Canceled => return,
                error.ConnectionAborted => continue,
                else => fail("accept: {t}", .{err}),
            };
            connections.concurrent(s.io, handle, .{ s, stream }) catch |err| fail("no task for a connection: {t}", .{err});
        }
    }

    fn handle(s: *Server, stream: Io.net.Stream) void {
        const io = s.io;
        defer stream.close(io);
        var in: [4096]u8 = undefined;
        var out: [4096]u8 = undefined;
        var reader = stream.reader(io, &in);
        var writer = stream.writer(io, &out);
        var server: http.Server = .init(&reader.interface, &writer.interface);
        // The clients that must work keep their connection for later.
        var trusted = false;
        while (true) {
            var request = (if (trusted) server.receiveHead() else withLimit(
                io,
                options.patience,
                http.Server.receiveHead,
                .{&server},
            )) catch |err| switch (err) {
                error.HttpHeadersInvalid, error.HttpHeadersOversize => {
                    writer.interface.writeAll("HTTP/1.1 400 Bad Request\r\nconnection: close\r\ncontent-length: 0\r\n\r\n") catch return;
                    writer.interface.flush() catch return;
                    return;
                },
                else => return,
            };
            trusted = trusted or std.mem.find(u8, request.head_buffer, "x-trusted") != null;
            s.respond(&request) catch return;
            if (!request.head.keep_alive) return;
        }
    }

    fn respond(s: *Server, request: *http.Server.Request) !void {
        const io = s.io;
        var target_buffer: [64]u8 = undefined;
        if (request.head.target.len > target_buffer.len) return request.respond("", .{ .status = .uri_too_long });
        const target = target_buffer[0..request.head.target.len];
        @memcpy(target, request.head.target);
        var parts = std.mem.splitScalar(u8, target, '/');
        _ = parts.next();
        const Endpoint = enum { hello, bytes, echo, file, slow, fan };
        const endpoint = std.meta.stringToEnum(Endpoint, parts.next() orelse "") orelse
            return request.respond("", .{ .status = .not_found });
        const a = std.fmt.parseInt(u32, parts.next() orelse "0", 10) catch return request.respond("", .{ .status = .bad_request });
        const b = std.fmt.parseInt(u32, parts.next() orelse "0", 10) catch return request.respond("", .{ .status = .bad_request });
        var buffer: [4096]u8 = undefined;
        switch (endpoint) {
            .hello => try request.respond("hello", .{}),
            .bytes => {
                var body = try request.respondStreaming(&buffer, .{ .content_length = if (b % 2 == 0) a else null });
                var chunk: [1000]u8 = undefined;
                var position: usize = 0;
                while (position < a) {
                    const part = chunk[0..@min(chunk.len, a - position)];
                    fill(part, b, position);
                    try body.writer.writeAll(part);
                    position += part.len;
                }
                try body.end();
            },
            .echo => {
                const reader = try request.readerExpectContinue(&buffer);
                const content = try reader.allocRemaining(s.gpa, .limited(1 << 20));
                defer s.gpa.free(content);
                try request.respond(content, .{});
            },
            .file => {
                var file_buffer: [4096]u8 = undefined;
                var file = s.file.reader(io, &file_buffer);
                try file.seekTo(a);
                var body = try request.respondStreaming(&buffer, .{ .content_length = b });
                if (try body.writer.sendFileAll(&file, .limited(b)) != b) return error.ShortFile;
                try body.end();
            },
            .slow => {
                try io.sleep(.fromMilliseconds(a), .awake);
                try request.respond("slow", .{});
            },
            .fan => {
                // Some parts of the answer from tasks, and a fast one of two.
                var parts_: [8]u64 = undefined;
                var group: Io.Group = .init;
                defer group.cancel(io);
                for (&parts_, 0..) |*part, i| try group.concurrent(io, sum, .{ a + @as(u32, @intCast(i)), part });
                const winner = try withLimit(io, 60_000, first, .{io});
                try group.await(io);
                var total: u64 = winner;
                for (parts_) |part| total +%= part;
                const text = try std.fmt.bufPrint(&buffer, "{d}", .{total});
                try request.respond(text, .{});
            },
        }
    }

    fn sum(seed: u32, result: *u64) void {
        var prng: std.Random.DefaultPrng = .init(seed);
        result.* = 0;
        for (0..100) |_| result.* +%= prng.next();
    }

    fn first(io: Io) (Io.Cancelable || Io.ConcurrentError)!u64 {
        var a = try io.concurrent(Io.sleep, .{ io, .fromSeconds(3600), .awake });
        defer a.cancel(io) catch {};
        try io.sleep(.fromMicroseconds(100), .awake);
        return 7;
    }
};

/// Runs `function` in a task of its own, and cancels it if it takes too long.
fn withLimit(
    io: Io,
    milliseconds: u32,
    comptime function: anytype,
    arguments: std.meta.ArgsTuple(@TypeOf(function)),
) (Io.Cancelable || Io.ConcurrentError || error{TooLate} || @typeInfo(Result(function)).error_union.error_set)!@typeInfo(Result(function)).error_union.payload {
    const Outcome = union(enum) { done: Result(function), late: Io.Cancelable!void };
    var buffer: [2]Outcome = undefined;
    var select: Io.Select(Outcome) = .init(io, &buffer);
    defer select.cancelDiscard();
    try select.concurrent(.done, function, arguments);
    try select.concurrent(.late, Io.sleep, .{ io, .fromMilliseconds(milliseconds), .awake });
    switch (try select.await()) {
        .done => |result| return result,
        .late => |result| {
            try result;
            return error.TooLate;
        },
    }
}

fn Result(comptime function: anytype) type {
    return @typeInfo(@TypeOf(function)).@"fn".return_type.?;
}

/// The content depends on `seed` and the position.
fn fill(buffer: []u8, seed: u32, position: usize) void {
    for (buffer, position..) |*byte, i| byte.* = @truncate((i +% seed) *% 0x9e3779b1 >> 13);
}

// The clients

const Kind = enum {
    // These have to work.
    hello,
    bytes,
    echo,
    file,
    slow,
    fan,
    /// Sends the request in small pieces.
    trickle,
    /// Several requests at once.
    pipeline,
    /// Sends its end before it reads the answer.
    half_close,
    // These do something wrong, and the server has to hang up.
    /// Never ends the head.
    stall,
    /// Sends nothing.
    silent,
    garbage,
    // These leave.
    vanish,
    /// Resets the connection during the answer.
    reset,
    /// Is canceled at any point.
    canceled,
};

const Client = struct {
    gpa: std.mem.Allocator,
    io: Io,
    http: *http.Client,
    address: Io.net.IpAddress,
    server: *Server,
    /// Set before the server goes away. Anything can fail then.
    closing: *const std.atomic.Value(bool),
    /// Set when no new requests are wanted.
    ending: *const std.atomic.Value(bool),
    prng: std.Random.DefaultPrng,

    fn run(client: Client) Io.Cancelable!void {
        var c = client;
        while (!c.ending.load(.monotonic)) {
            try c.io.checkCancel();
            const kind = c.choose();
            const start = Io.Timestamp.now(c.io, .awake);
            c.perform(kind) catch |err| {
                if (c.closing.load(.seq_cst)) return;
                fail("{t}: {t}", .{ kind, err });
            };
            stats.add(kind, start.untilNow(c.io, .awake));
        }
    }

    fn choose(c: *Client) Kind {
        const r = c.prng.random();
        while (true) {
            const kind: Kind = @fromBackingInt(@intCast(r.uintLessThan(u32, @typeInfo(Kind).@"enum".field_names.len)));
            switch (kind) {
                // They take a second, in which others do hundreds of requests.
                .stall, .silent => if (r.uintLessThan(u32, 100) != 0) continue,
                else => {},
            }
            return kind;
        }
    }

    fn perform(c: *Client, kind: Kind) anyerror!void {
        const r = c.prng.random();
        switch (kind) {
            .hello, .bytes, .echo, .file, .slow, .fan => try c.ask(kind, r.int(u64)),
            .trickle => {
                const stream = try c.connect();
                defer stream.close(c.io);
                var rest: []const u8 = "GET /hello HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n";
                var writer = stream.writer(c.io, &.{});
                while (rest.len != 0) {
                    const n = r.intRangeAtMost(usize, 1, @min(rest.len, 20));
                    try writer.interface.writeAll(rest[0..n]);
                    rest = rest[n..];
                    try c.io.sleep(.fromMicroseconds(r.uintLessThan(u32, 1000)), .awake);
                }
                try c.expectHello(stream, 1);
            },
            .pipeline => {
                const stream = try c.connect();
                defer stream.close(c.io);
                var requests: [1024]u8 = undefined;
                var writer = stream.writer(c.io, &requests);
                for (0..9) |_| try writer.interface.writeAll("GET /hello HTTP/1.1\r\nhost: x\r\n\r\n");
                try writer.interface.writeAll("GET /hello HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
                try writer.interface.flush();
                try c.expectHello(stream, 10);
            },
            .half_close => {
                const stream = try c.connect();
                defer stream.close(c.io);
                var writer = stream.writer(c.io, &.{});
                try writer.interface.writeAll("GET /hello HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n");
                try stream.shutdown(c.io, .send);
                try c.expectHello(stream, 1);
            },
            .stall => try c.expectHangUp("GET /hello HTTP/1.1\r\nhos", false),
            .silent => try c.expectHangUp("", false),
            .garbage => {
                var bytes: [300]u8 = undefined;
                for (&bytes) |*byte| byte.* = r.intRangeAtMost(u8, 'a', 'z');
                bytes[bytes.len - 4 ..].* = "\r\n\r\n".*;
                try c.expectHangUp(&bytes, true);
            },
            .vanish => (try c.connect()).close(c.io),
            .reset => {
                const stream = try c.connect();
                defer {
                    // Drops what has not been sent or read.
                    const linger: linux.linger = .{ .onoff = 1, .linger = 0 };
                    _ = linux.setsockopt(stream.socket.handle, linux.SOL.SOCKET, linux.SO.LINGER, @ptrCast(&linger), @sizeOf(linux.linger));
                    stream.close(c.io);
                }
                var writer = stream.writer(c.io, &.{});
                try writer.interface.writeAll("GET /bytes/5000000/1 HTTP/1.1\r\nhost: x\r\n\r\n");
                var buffer: [1000]u8 = undefined;
                var reader = stream.reader(c.io, &buffer);
                try reader.interface.discardAll(r.uintLessThan(usize, 100_000));
            },
            .canceled => {
                const S = struct {
                    fn ask(client: *Client, what: Kind, seed: u64) bool {
                        client.ask(what, seed) catch return false;
                        return true;
                    }
                };
                const what: Kind = @fromBackingInt(@intCast(r.uintLessThan(u32, @backingInt(Kind.fan) + 1)));
                // It does not use the generator of this one.
                var future = try c.io.concurrent(S.ask, .{ c, what, r.int(u64) });
                const wait = r.uintLessThan(u32, 3_000);
                c.io.sleep(.fromMicroseconds(if (r.boolean()) wait else wait / 30), .awake) catch |err| {
                    _ = future.cancel(c.io);
                    return err;
                };
                const start = Io.Timestamp.now(c.io, .awake);
                _ = future.cancel(c.io);
                checkCancelTime(c.io, start, @tagName(what));
            },
        }
    }

    fn connect(c: *Client) !Io.net.Stream {
        return c.address.connect(c.io, .{ .mode = .stream });
    }

    /// A request through `std.http.Client`.
    fn ask(c: *Client, kind: Kind, seed: u64) !void {
        var prng: std.Random.DefaultPrng = .init(seed);
        const r = prng.random();
        // Mostly small, sometimes a lot.
        const len = r.uintLessThan(u32, @as(u32, 1) << r.uintLessThan(u5, if (kind == .echo) 18 else 21));
        const salt = r.uintLessThan(u32, 1000);
        const position: u32 = r.uintLessThan(u32, 100_000);
        var text: [100]u8 = undefined;
        const port = c.address.getPort();
        const url = switch (kind) {
            .hello, .echo => std.fmt.bufPrint(&text, "http://127.0.0.1:{d}/{t}", .{ port, kind }),
            .bytes => std.fmt.bufPrint(&text, "http://127.0.0.1:{d}/bytes/{d}/{d}", .{ port, len, salt }),
            .file => std.fmt.bufPrint(&text, "http://127.0.0.1:{d}/file/{d}/{d}", .{ port, position, len % 300_000 }),
            .slow => std.fmt.bufPrint(&text, "http://127.0.0.1:{d}/slow/{d}", .{ port, salt % 20 }),
            .fan => std.fmt.bufPrint(&text, "http://127.0.0.1:{d}/fan/{d}", .{ port, salt }),
            else => unreachable,
        } catch unreachable;
        var request = try c.http.request(if (kind == .echo) .POST else .GET, try .parse(url), .{
            .extra_headers = &.{.{ .name = "x-trusted", .value = "1" }},
        });
        defer request.deinit();
        // In Zig 0.17.1 `deinit` keeps a connection for reuse although sending a
        // request on it failed or was canceled halfway. The next request would
        // then be taken for the rest of this one.
        errdefer request.connection.?.closing = true;
        const content = try c.gpa.alloc(u8, if (kind == .echo) len else 0);
        defer c.gpa.free(content);
        if (kind == .echo) {
            fill(content, salt, 0);
            var buffer: [1024]u8 = undefined;
            request.transfer_encoding = if (salt % 2 == 0) .chunked else .{ .content_length = len };
            var body = try request.sendBodyUnflushed(&buffer);
            try body.writer.writeAll(content);
            try body.end();
            try request.connection.?.flush();
        } else try request.sendBodiless();
        var response = try request.receiveHead(&.{});
        if (response.head.status != .ok) return error.WrongStatus;
        var buffer: [2048]u8 = undefined;
        const reader = response.reader(&buffer);
        switch (kind) {
            .hello => try expectText(reader, "hello"),
            .slow => try expectText(reader, "slow"),
            .fan => {
                var total: u64 = 7;
                for (0..8) |i| {
                    var part: u64 = undefined;
                    Server.sum(salt + @as(u32, @intCast(i)), &part);
                    total +%= part;
                }
                try expectText(reader, std.fmt.bufPrint(&text, "{d}", .{total}) catch unreachable);
            },
            .bytes, .echo => {
                var got: [3000]u8 = undefined;
                var expected: [3000]u8 = undefined;
                var at: usize = 0;
                while (true) {
                    const n = try reader.readSliceShort(&got);
                    if (n == 0) break;
                    fill(expected[0..n], salt, at);
                    if (!std.mem.eql(u8, got[0..n], expected[0..n])) return error.WrongContent;
                    at += n;
                    // Some read slowly.
                    if (salt % 8 == 0) try c.io.sleep(.fromMicroseconds(20), .awake);
                }
                if (at != len) return error.WrongLength;
            },
            .file => {
                var got: [3000]u8 = undefined;
                var expected: [3000]u8 = undefined;
                var at: usize = 0;
                while (true) {
                    const n = try reader.readSliceShort(&got);
                    if (n == 0) break;
                    if (try c.server.file.readPositionalAll(c.io, expected[0..n], position + at) != n) return error.ShortFile;
                    if (!std.mem.eql(u8, got[0..n], expected[0..n])) return error.WrongContent;
                    at += n;
                }
                if (at != len % 300_000) return error.WrongLength;
            },
            else => unreachable,
        }
    }

    fn expectText(reader: *Io.Reader, expected: []const u8) !void {
        var buffer: [64]u8 = undefined;
        const n = try reader.readSliceShort(&buffer);
        if (!std.mem.eql(u8, buffer[0..n], expected)) {
            std.debug.print("got \"{f}\" instead of \"{s}\"\n", .{ std.ascii.hexEscape(buffer[0..n], .lower), expected });
            return error.WrongContent;
        }
    }

    /// Reads `count` answers and the end.
    fn expectHello(c: *Client, stream: Io.net.Stream, count: usize) !void {
        var buffer: [2048]u8 = undefined;
        var reader = stream.reader(c.io, &buffer);
        for (0..count) |_| {
            const status = try reader.interface.takeDelimiterInclusive('\n');
            if (!std.mem.eql(u8, status, "HTTP/1.1 200 OK\r\n")) return error.WrongStatus;
            while (!std.mem.eql(u8, try reader.interface.takeDelimiterInclusive('\n'), "\r\n")) {}
            if (!std.mem.eql(u8, try reader.interface.take(5), "hello")) return error.WrongContent;
        }
        if (try reader.interface.discardRemaining() != 0) return error.TooMuch;
    }

    fn expectHangUp(c: *Client, bytes: []const u8, answer: bool) !void {
        const stream = try c.connect();
        defer stream.close(c.io);
        var writer = stream.writer(c.io, &.{});
        try writer.interface.writeAll(bytes);
        var buffer: [512]u8 = undefined;
        var reader = stream.reader(c.io, &buffer);
        const n = try withLimit(c.io, options.patience + cancel_limit, Io.Reader.discardRemaining, .{&reader.interface});
        if ((n != 0) != answer) return error.WrongAnswer;
    }
};

// What happened

const Stats = struct {
    const kinds = @typeInfo(Kind).@"enum".field_names;
    count: [kinds.len]std.atomic.Value(u64) = @splat(.init(0)),
    /// Requests for `hello` that took up to 2^i microseconds.
    times: [40]std.atomic.Value(u64) = @splat(.init(0)),
    /// In milliseconds
    cancel_max: std.atomic.Value(u64) = .init(0),

    fn add(s: *Stats, kind: Kind, duration: Io.Duration) void {
        _ = s.count[@backingInt(kind)].fetchAdd(1, .monotonic);
        if (kind != .hello) return;
        const us: u64 = @intCast(@max(1, duration.toMicroseconds()));
        _ = s.times[std.math.log2_int_ceil(u64, us)].fetchAdd(1, .monotonic);
    }

    fn total(s: *const Stats) u64 {
        var n: u64 = 0;
        for (&s.count) |*count| n += count.load(.monotonic);
        return n;
    }

    fn quantile(s: *const Stats, per_mille: u64) u64 {
        var all: u64 = 0;
        for (&s.times) |*n| all += n.load(.monotonic);
        var seen: u64 = 0;
        for (&s.times, 0..) |*n, i| {
            seen += n.load(.monotonic);
            if (seen * 1000 >= all * per_mille) return @as(u64, 1) << @intCast(i);
        }
        return 0;
    }

    fn print(s: *const Stats) void {
        std.debug.print("  {d} requests:", .{s.total()});
        for (kinds, &s.count) |name, *n| std.debug.print(" {s} {d}", .{ name, n.load(.monotonic) });
        std.debug.print("\n  hello: half within {d} us, 99% {d}, 99.9% {d}, all {d}; canceling took up to {d} ms\n", .{
            s.quantile(500), s.quantile(990), s.quantile(999), s.quantile(1000), s.cancel_max.load(.monotonic),
        });
    }

    /// A test that did nothing must not pass.
    fn checkComplete(s: *const Stats, seconds: i64) void {
        if (seconds < 5) return;
        for (kinds, &s.count) |name, *n| if (n.load(.monotonic) == 0) fail("no {s} at all", .{name});
    }
};
var stats: Stats = .{};

/// On a thread of its own, without the runtime under test.
const Watchdog = struct {
    var stop: Io.Event = .unset;

    fn run(io: Io) void {
        var last: u64 = 0;
        var idle: u32 = 0;
        while (true) {
            stop.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } }) catch |err| switch (err) {
                error.Timeout => {
                    const now = stats.total();
                    idle = if (now == last) idle + 1 else 0;
                    last = now;
                    if (idle >= options.hang) {
                        std.debug.print("FAILED: no progress for {d} s\n", .{idle});
                        stats.print();
                        // Leaves a core dump to look at.
                        std.process.abort();
                    }
                    continue;
                },
                error.Canceled => unreachable,
            };
            return;
        }
    }
};

fn countDescriptors(io: Io) !usize {
    var dir = try Io.Dir.cwd().openDir(io, "/proc/self/fd", .{ .iterate = true });
    defer dir.close(io);
    var iterator = dir.iterate();
    var n: usize = 0;
    while (try iterator.next(io)) |_| n += 1;
    return n - 1;
}

fn residentMemory(io: Io) !usize {
    var buffer: [200]u8 = undefined;
    const text = try Io.Dir.cwd().readFile(io, "/proc/self/statm", &buffer);
    var parts = std.mem.splitScalar(u8, text, ' ');
    _ = parts.next();
    return try std.fmt.parseInt(usize, parts.next().?, 10) * std.heap.pageSize();
}
