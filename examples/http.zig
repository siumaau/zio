//! An HTTP server with what a service needs besides answers: time limits, a limit
//! on connections, an orderly end on SIGTERM, and `std.Io.Threaded` where io_uring
//! is not available. To start your own from, copy it and change `route`.
//!
//!     zig build example-http -Doptimize=safe -- --port=8080
//!     curl http://127.0.0.1:8080/ --data-binary hello http://127.0.0.1:8080/echo
//!
//! There is no TLS in `std.http.Server`, so put a proxy in front of it.
const std = @import("std");
const Io = std.Io;
const http = std.http;
const linux = std.os.linux;
const zio = @import("zio");
const log = std.log.scoped(.http);

const Config = struct {
    address: []const u8 = "127.0.0.1",
    /// 0 for any
    port: u16 = 8080,
    io: enum {
        /// io_uring, or threads where it is not available
        auto,
        zio,
        threaded,
    } = .auto,
    /// Threads that run tasks. More than one needs `route` to lock what it shares.
    workers: u16 = 1,
    /// Further ones wait in the queue of the kernel.
    connections: u32 = 1000,
    /// The most bytes of a request that are kept in memory.
    body: u32 = 1 << 20,
    // Time limits in milliseconds
    /// How long a connection may be open without a request.
    idle: u32 = 60_000,
    /// How long the head of a request may take.
    head: u32 = 10_000,
    /// How long the rest of the request and the answer may take.
    request: u32 = 30_000,
    /// How long to wait for requests that are being answered after SIGTERM.
    grace: u32 = 10_000,

    fn parse(arguments: []const [:0]const u8) !Config {
        var config: Config = .{};
        next: for (arguments) |argument| {
            inline for (@typeInfo(Config).@"struct".field_names) |name| {
                if (std.mem.cutPrefix(u8, argument, "--" ++ name ++ "=")) |text| {
                    const T = @FieldType(Config, name);
                    @field(config, name) = switch (@typeInfo(T)) {
                        .int => try std.fmt.parseInt(T, text, 10),
                        .@"enum" => std.meta.stringToEnum(T, text) orelse return error.InvalidArgument,
                        else => text,
                    };
                    continue :next;
                }
            }
            log.err("unknown argument: {s}", .{argument});
            return error.InvalidArgument;
        }
        if (config.connections == 0) return error.InvalidArgument;
        return config;
    }
};

pub fn main(init: std.process.Init) !void {
    const config: Config = try .parse((try init.minimal.args.toSlice(init.arena.allocator()))[1..]);
    if (config.io != .threaded) {
        var runtime: zio.Runtime = undefined;
        if (runtime.init(init.gpa, .{
            .environ = init.minimal.environ,
            .workers = config.workers,
            // One for each connection, and room for those that `route` starts
            .max_tasks = @as(usize, config.connections) * 2 + 100,
        })) |_| {
            defer runtime.deinit();
            return run(runtime.io(), init.gpa, config);
        } else |err| switch (err) {
            error.IoUringUnsupported, error.PermissionDenied => {
                if (config.io == .zio) return err;
                log.warn("no io_uring ({t}), using a thread for each connection", .{err});
            },
            else => return err,
        }
    }
    var threaded: Io.Threaded = .init(init.gpa, .{ .environ = init.minimal.environ });
    defer threaded.deinit();
    return run(threaded.io(), init.gpa, config);
}

// From here on nothing knows which `Io` it uses.

fn run(io: Io, gpa: std.mem.Allocator, config: Config) !void {
    var signals: Signals = try .init();
    defer signals.deinit(io);
    const address: Io.net.IpAddress = try .parse(config.address, config.port);
    var server: Server = .{
        .io = io,
        .gpa = gpa,
        .config = config,
        .listener = try address.listen(io, .{ .reuse_address = true, .kernel_backlog = 1024 }),
        .slots = .{ .permits = config.connections },
    };
    var accepting = io.concurrent(Server.accept, .{&server}) catch |err| {
        server.listener.deinit(io);
        return err;
    };
    log.info("listening on {f}", .{server.listener.socket.address});
    const result = signals.wait(io);
    log.info("shutting down", .{});
    // Nothing was accepted after this returns, and new clients are refused.
    accepting.cancel(io);
    server.listener.deinit(io);
    server.finish();
    log.info("done", .{});
    return result;
}

/// Turns SIGTERM and SIGINT into something that a task can wait for. The second
/// one ends the program at once.
const Signals = struct {
    read_end: Io.File,

    /// Not closed, since a handler could be running.
    var write_end: linux.fd_t = undefined;

    fn init() !Signals {
        var ends: [2]linux.fd_t = undefined;
        if (linux.errno(linux.pipe2(&ends, .{ .CLOEXEC = true })) != .SUCCESS) return error.SystemResources;
        write_end = ends[1];
        const action: linux.Sigaction = .{
            .handler = .{ .handler = handle },
            .mask = linux.sigemptyset(),
            .flags = linux.SA.RESTART | linux.SA.RESETHAND,
        };
        for ([_]linux.SIG{ .TERM, .INT }) |signal| {
            if (linux.errno(linux.sigaction(signal, &action, null)) != .SUCCESS) return error.Unexpected;
        }
        return .{ .read_end = .{ .handle = ends[0], .flags = .{ .nonblocking = false } } };
    }

    /// Only a system call is safe here.
    fn handle(_: linux.SIG) callconv(.c) void {
        _ = linux.write(write_end, "x", 1);
    }

    fn wait(s: Signals, io: Io) !void {
        var buffer: [1]u8 = undefined;
        _ = try s.read_end.readStreaming(io, &.{&buffer});
    }

    fn deinit(s: Signals, io: Io) void {
        s.read_end.close(io);
    }
};

const Server = struct {
    io: Io,
    gpa: std.mem.Allocator,
    config: Config,
    listener: Io.net.Server,
    /// One for each connection that can still be accepted.
    slots: Io.Semaphore,
    connections: Io.Group = .init,

    /// Protects the rest.
    mutex: Io.Mutex = .init,
    /// Connections without a request
    idle: std.DoublyLinkedList = .{},
    finishing: bool = false,

    /// Until it is canceled.
    fn accept(s: *Server) void {
        const io = s.io;
        while (true) {
            s.slots.wait(io) catch return;
            const stream = s.listener.accept(io) catch |err| {
                s.slots.post(io);
                switch (err) {
                    error.Canceled => return,
                    error.ConnectionAborted => continue,
                    else => {},
                }
                // Such as too many open files. It may pass.
                log.err("cannot accept: {t}", .{err});
                io.sleep(.fromMilliseconds(100), .awake) catch return;
                continue;
            };
            s.connections.concurrent(io, serve, .{ s, stream }) catch |err| {
                log.err("no task for a connection: {t}", .{err});
                stream.close(io);
                s.slots.post(io);
            };
        }
    }

    /// Lets requests be answered for a while, and then ends the connections.
    fn finish(s: *Server) void {
        const io = s.io;
        const deadline = after(io, s.config.grace);
        {
            s.mutex.lockUncancelable(io);
            defer s.mutex.unlock(io);
            s.finishing = true;
            // They see the end of the stream.
            var node = s.idle.first;
            while (node) |n| : (node = n.next) {
                const c: *Connection = @alignCast(@fieldParentPtr("node", n));
                c.stream.shutdown(io, .recv) catch {};
            }
        }
        for (0..s.config.connections) |i| {
            s.slots.waitTimeout(io, deadline) catch {
                log.warn("ending {d} connections that did not finish", .{s.config.connections - i});
                break;
            };
        }
        s.connections.cancel(io);
    }

    fn serve(s: *Server, stream: Io.net.Stream) void {
        const io = s.io;
        defer s.slots.post(io);
        defer stream.close(io);
        var in: [8192]u8 = undefined;
        var out: [8192]u8 = undefined;
        var c: Connection = .init(io, stream, &in, &out);
        var protocol: http.Server = .init(&c.reader, &c.writer);
        while (true) {
            c.deadline = after(io, s.config.idle);
            if (!s.waitForRequest(&c)) return;
            c.deadline = after(io, s.config.head);
            var request = protocol.receiveHead() catch |err| {
                const status: http.Status = switch (err) {
                    error.HttpHeadersInvalid => .bad_request,
                    error.HttpHeadersOversize => .request_header_fields_too_large,
                    else => return,
                };
                c.writer.print("HTTP/1.1 {d} {s}\r\nconnection: close\r\ncontent-length: 0\r\n\r\n", .{
                    @backingInt(status), status.phrase().?,
                }) catch return;
                c.writer.flush() catch return;
                return c.linger();
            };
            c.deadline = after(io, s.config.request);
            var exchange: Exchange = .{ .server = s, .request = &request };
            route(&exchange) catch |err| {
                // Mostly clients that left. Parts of an answer may have been sent, so
                // there is no way to tell them.
                log.debug("request failed: {t}", .{err});
                return;
            };
            if (!exchange.keep_alive) return c.linger();
        }
    }

    /// Returns false if the connection ends before that.
    fn waitForRequest(s: *Server, c: *Connection) bool {
        {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            if (s.finishing) return false;
            s.idle.append(&c.node);
        }
        defer {
            s.mutex.lockUncancelable(s.io);
            defer s.mutex.unlock(s.io);
            s.idle.remove(&c.node);
        }
        _ = c.reader.peekGreedy(1) catch return false;
        return true;
    }

    fn isFinishing(s: *Server) bool {
        s.mutex.lockUncancelable(s.io);
        defer s.mutex.unlock(s.io);
        return s.finishing;
    }
};

fn after(io: Io, milliseconds: u32) Io.Timeout {
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(milliseconds), .clock = .awake } };
    return timeout.toDeadline(io);
}

/// Reads and writes fail once `deadline` has passed. The reader and the writer of
/// `Io.net.Stream` would wait forever.
const Connection = struct {
    io: Io,
    stream: Io.net.Stream,
    deadline: Io.Timeout = .none,
    reader: Io.Reader,
    writer: Io.Writer,
    /// In `Server.idle`
    node: std.DoublyLinkedList.Node = .{},

    fn init(io: Io, stream: Io.net.Stream, in: []u8, out: []u8) Connection {
        return .{
            .io = io,
            .stream = stream,
            .reader = .{ .vtable = &.{ .stream = streamTo, .readVec = readVec }, .buffer = in, .seek = 0, .end = 0 },
            .writer = .{ .vtable = &.{ .drain = drain }, .buffer = out },
        };
    }

    fn streamTo(r: *Io.Reader, w: *Io.Writer, limit: Io.Limit) Io.Reader.StreamError!usize {
        var data: [1][]u8 = .{limit.slice(try w.writableSliceGreedy(1))};
        const n = try readVec(r, &data);
        w.advance(n);
        return n;
    }

    fn readVec(r: *Io.Reader, data: [][]u8) Io.Reader.Error!usize {
        const c: *Connection = @alignCast(@fieldParentPtr("reader", r));
        var buffers: [8][]u8 = undefined;
        // What does not fit into `data` goes to the buffer of the reader.
        const count, const size = try r.writableVector(&buffers, data);
        const result = c.io.operateTimeout(.{ .net_read = .{
            .socket_handle = c.stream.socket.handle,
            .data = buffers[0..count],
        } }, c.deadline) catch return error.ReadFailed;
        const n = (result.net_read catch return error.ReadFailed).data_len;
        if (n == 0) return error.EndOfStream;
        if (n <= size) return n;
        r.end += n - size;
        return size;
    }

    fn drain(w: *Io.Writer, data: []const []const u8, splat: usize) Io.Writer.Error!usize {
        const c: *Connection = @alignCast(@fieldParentPtr("writer", w));
        const result = c.io.operateTimeout(.{ .net_write = .{
            .socket_handle = c.stream.socket.handle,
            .header = w.buffered(),
            .data = data,
            .splat = splat,
        } }, c.deadline) catch return error.WriteFailed;
        return w.consume(result.net_write catch return error.WriteFailed);
    }

    /// Closing a socket with unread data makes the kernel discard the answer that
    /// was sent before. So read on for a moment.
    fn linger(c: *Connection) void {
        c.stream.shutdown(c.io, .send) catch return;
        c.deadline = after(c.io, 1000);
        c.reader.tossBuffered();
        c.reader.discardAll(1 << 20) catch {};
    }
};

/// One request and its answer.
const Exchange = struct {
    server: *Server,
    request: *http.Server.Request,
    /// Whether another request can follow.
    keep_alive: bool = true,

    fn answer(e: *Exchange, status: http.Status, content: []const u8) !void {
        // The rest of a request that was refused is not worth reading.
        const refused = status.class() != .success;
        e.keep_alive = e.request.head.keep_alive and !refused and !e.server.isFinishing();
        try e.request.respond(content, .{
            .status = status,
            .keep_alive = e.keep_alive,
            .extra_headers = &.{.{ .name = "content-type", .value = "text/plain" }},
        });
    }

    /// The caller has to free the result. Returns null if the request was refused.
    fn readBody(e: *Exchange) !?[]u8 {
        const limit = e.server.config.body;
        if ((e.request.head.content_length orelse 0) > limit) {
            // Without asking for it, if the client waits for that
            e.request.head.expect = null;
            try e.answer(.payload_too_large, "");
            return null;
        }
        var buffer: [1024]u8 = undefined;
        const reader = try e.request.readerExpectContinue(&buffer);
        return reader.allocRemaining(e.server.gpa, .limited(limit)) catch |err| switch (err) {
            error.StreamTooLong => {
                try e.answer(.payload_too_large, "");
                return null;
            },
            else => |other| return other,
        };
    }
};

// The service. Everything above stays the same for others.

fn route(e: *Exchange) !void {
    const head = &e.request.head;
    if (head.expect) |expect| {
        const known = std.ascii.eqlIgnoreCase(expect, "100-continue");
        head.expect = if (known) "100-continue" else null; // the case matters to std
        if (!known) return e.answer(.expectation_failed, "");
    }
    const path = head.target[0 .. std.mem.findScalar(u8, head.target, '?') orelse head.target.len];
    if (std.mem.eql(u8, path, "/")) {
        if (head.method != .GET and head.method != .HEAD) return e.answer(.method_not_allowed, "");
        return e.answer(.ok, "hello\n");
    }
    if (std.mem.eql(u8, path, "/echo")) {
        if (head.method != .POST) return e.answer(.method_not_allowed, "");
        const body = try e.readBody() orelse return;
        defer e.server.gpa.free(body);
        return e.answer(.ok, body);
    }
    return e.answer(.not_found, "");
}
