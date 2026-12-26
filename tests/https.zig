//! Requests over TLS with `std.http.Client`, answered by the server of OpenSSL,
//! which has to be installed. A service talks to others like that.
const std = @import("std");
const Io = std.Io;
const http = std.http;
const zio = @import("zio");
const Allocator = std.mem.Allocator;

const size = 2_000_000;

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    var name_buffer: [64]u8 = undefined;
    const path = try std.mem.print(&name_buffer, ".zig-cache/tmp/https-{d}", .{std.os.linux.getpid()});
    const cwd = Io.Dir.cwd();
    var dir = try cwd.createDirPathOpen(io, path, .{});
    defer cwd.deleteTree(io, path) catch {};
    defer dir.close(io);
    const contents = try init.gpa.alloc(u8, size);
    defer init.gpa.free(contents);
    var prng: std.Random.DefaultPrng = .init(1);
    prng.random().bytes(contents);
    try dir.writeFile(io, .{ .sub_path = "file", .data = contents });
    // `std` supports fewer kinds of certificates than OpenSSL does.
    for ([_][3][]const u8{
        .{ "-tls1_3", "ec", "ec_paramgen_curve:prime256v1" },
        .{ "-tls1_2", "rsa", "rsa_keygen_bits:2048" },
    }) |variant| {
        const version, const algorithm, const parameter = variant;
        const made = try std.process.run(init.gpa, io, .{ .cwd = .{ .dir = dir }, .argv = &.{
            "openssl", "req",      "-x509",    "-nodes",        "-days",   "2",
            "-newkey", algorithm,  "-pkeyopt", parameter,       "-keyout", "key.pem",
            "-out",    "cert.pem", "-subj",    "/CN=localhost", "-addext", "subjectAltName=DNS:localhost",
        } });
        defer init.gpa.free(made.stdout);
        defer init.gpa.free(made.stderr);
        if (!made.term.success()) {
            std.debug.print("{s}\n", .{made.stderr});
            return error.Certificate;
        }
        var server = try std.process.spawn(io, .{
            .cwd = .{ .dir = dir },
            .argv = &.{ "openssl", "s_server", "-accept", "127.0.0.1:0", "-cert", "cert.pem", "-key", "key.pem", "-WWW", version },
            .stdout = .pipe,
            .stderr = .ignore,
        });
        defer server.kill(io);
        const port = try listeningPort(io, server.stdout.?);
        // It goes on to write there.
        var draining = try io.concurrent(drain, .{ io, server.stdout.? });
        defer draining.cancel(io);
        for ([_]u16{ 0, 1, 4 }) |workers| {
            var safe: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{});
            const gpa = safe.allocator();
            if (workers == 0) {
                // To tell problems of std from ours
                var threaded: Io.Threaded = .init(gpa, .{ .environ = init.minimal.environ });
                defer threaded.deinit();
                try check(gpa, threaded.io(), dir, port, contents);
            } else {
                var runtime: zio.Runtime = undefined;
                try runtime.init(gpa, .{ .environ = init.minimal.environ, .workers = workers });
                defer runtime.deinit();
                try check(gpa, runtime.io(), dir, port, contents);
            }
            if (safe.deinit() != 0) return error.Leak;
        }
    }
    std.debug.print("HTTPS works\n", .{});
}

fn listeningPort(io: Io, output: Io.File) !u16 {
    var buffer: [1000]u8 = undefined;
    var reader = output.readerStreaming(io, &buffer);
    while (true) {
        const line = try reader.interface.takeDelimiterExclusive('\n');
        reader.interface.toss(1);
        if (std.mem.startsWith(u8, line, "ACCEPT ")) {
            const colon = std.mem.findScalarLast(u8, line, ':') orelse return error.BadOutput;
            return std.fmt.parseInt(u16, line[colon + 1 ..], 10);
        }
    }
}

fn drain(io: Io, output: Io.File) void {
    var buffer: [1000]u8 = undefined;
    while (output.readStreaming(io, &.{&buffer})) |_| {} else |_| {}
}

const Client = struct {
    client: http.Client,

    fn init(gpa: Allocator, io: Io, dir: ?Io.Dir) !Client {
        var c: Client = .{ .client = .{ .allocator = gpa, .io = io, .now = Io.Clock.real.now(io) } };
        errdefer c.client.deinit();
        if (dir) |d| try c.client.ca_bundle.addCertsFromFilePath(gpa, io, c.client.now.?, d, "cert.pem");
        return c;
    }

    fn get(c: *Client, host: []const u8, port: u16, expected: []const u8) !void {
        var url_buffer: [100]u8 = undefined;
        const url = try std.mem.print(&url_buffer, "https://{s}:{d}/file", .{ host, port });
        var body: Io.Writer.Allocating = .init(c.client.allocator);
        defer body.deinit();
        // Not `fetch`, which panics if the connection fails within the body.
        var request = try c.client.request(.GET, try .parse(url), .{ .keep_alive = false });
        defer request.deinit();
        const connection = request.connection.?;
        request.sendBodiless() catch return connection.stream_writer.err.?;
        var response = request.receiveHead(&.{}) catch |err| switch (err) {
            error.ReadFailed => return connection.getReadError().?,
            else => |e| return e,
        };
        if (response.head.status != .ok) return error.BadStatus;
        _ = response.reader(&.{}).streamRemaining(&body.writer) catch |err| switch (err) {
            error.ReadFailed => return response.bodyErr() orelse connection.getReadError().?,
            error.WriteFailed => return error.OutOfMemory,
        };
        if (!std.mem.eql(u8, expected, body.written())) return error.BadContents;
    }
};

fn expectError(expected: anyerror, result: anyerror!void) !void {
    if (result) |_| return error.UnexpectedSuccess else |err| if (err != expected) {
        std.debug.print("{t} instead of {t}\n", .{ err, expected });
        return error.WrongError;
    }
}

fn check(gpa: Allocator, io: Io, dir: Io.Dir, port: u16, contents: []const u8) !void {
    const S = struct {
        fn get(c: *Client, p: u16, expected: []const u8) anyerror!void {
            return c.get("localhost", p, expected);
        }
    };
    var client: Client = try .init(gpa, io, dir);
    defer client.client.deinit();
    var futures: [8]Io.Future(anyerror!void) = undefined;
    for (&futures) |*future| future.* = try io.concurrent(S.get, .{ &client, port, contents });
    var failure: ?anyerror = null;
    for (&futures) |*future| future.await(io) catch |err| {
        failure = err;
    };
    if (failure) |err| return err;

    // Nobody vouches for the certificate, or it is for another name.
    var stranger: Client = try .init(gpa, io, null);
    defer stranger.client.deinit();
    try expectError(error.TlsInitializationFailed, stranger.get("localhost", port, contents));
    try expectError(error.TlsInitializationFailed, client.get("127.0.0.1", port, contents));

    // At any moment of the connection
    for (0..20) |i| {
        var another: Client = try .init(gpa, io, dir);
        defer another.client.deinit();
        var future = try io.concurrent(S.get, .{ &another, port, contents });
        try io.sleep(.fromMicroseconds(@intCast(i * 400)), .awake);
        if (future.cancel(io)) |_| {} else |err| if (err != error.Canceled) return err;
    }

    // A server that accepts but never says anything
    var silent = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(io, .{});
    defer silent.deinit(io);
    var future = try io.concurrent(S.get, .{ &client, silent.socket.address.getPort(), contents });
    const stream = try silent.accept(io);
    defer stream.close(io);
    try io.sleep(.fromMilliseconds(20), .awake);
    try expectError(error.Canceled, future.cancel(io));
}
