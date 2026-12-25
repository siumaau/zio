//! Tests of the `std.Io` interface from https://github.com/lalinsky/zio,
//! src/io.zig, adapted to run on the `Io` under test. They are licensed under
//! the MIT license:
//!
//! Copyright (c) 2025 Lukas Lalinsky
//!
//! Permission is hereby granted, free of charge, to any person obtaining a copy
//! of this software and associated documentation files (the "Software"), to deal
//! in the Software without restriction, including without limitation the rights
//! to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
//! copies of the Software, and to permit persons to whom the Software is
//! furnished to do so, subject to the following conditions:
//!
//! The above copyright notice and this permission notice shall be included in all
//! copies or substantial portions of the Software.
//!
//! THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//! IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//! FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
//! AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//! LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//! OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
//! SOFTWARE.
//!
//! ---
//!
//! This project includes code from the Zig standard library:
//!
//! Copyright (c) Zig contributors
//!
//! Permission is hereby granted, free of charge, to any person obtaining a copy
//! of this software and associated documentation files (the "Software"), to deal
//! in the Software without restriction, including without limitation the rights
//! to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
//! copies of the Software, and to permit persons to whom the Software is
//! furnished to do so, subject to the following conditions:
//!
//! The above copyright notice and this permission notice shall be included in
//! all copies or substantial portions of the Software.
//!
//! THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
//! IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
//! FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
//! AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
//! LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
//! OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
//! THE SOFTWARE.
const std = @import("std");
const Io = std.Io;
const backend = @import("backend");

fn testSendFileOverTcp(io: Io, header: []const u8, file_reader: *Io.File.Reader, limit: Io.Limit) ![]u8 {
    const Receiver = struct {
        fn run(io2: Io, server: *Io.net.Server, out: *anyerror![]u8) void {
            out.* = receive(io2, server);
        }

        fn receive(io2: Io, server: *Io.net.Server) ![]u8 {
            const peer = try server.accept(io2);
            defer peer.close(io2);
            var recv_buf: [256]u8 = undefined;
            var reader = peer.reader(io2, &recv_buf);
            return reader.interface.allocRemaining(std.testing.allocator, .unlimited);
        }
    };

    var server = try Io.net.IpAddress.listen(&.{ .ip4 = .loopback(0) }, io, .{ .reuse_address = true });
    defer server.deinit(io);

    var received: anyerror![]u8 = error.Unexpected;
    var future = io.async(Receiver.run, .{ io, &server, &received });
    defer future.cancel(io);

    const client = try Io.net.IpAddress.connect(&server.socket.address, io, .{ .mode = .stream });
    defer client.close(io);
    var send_buf: [64]u8 = undefined;
    var writer = client.writer(io, &send_buf);
    try writer.interface.writeAll(header);
    _ = try writer.interface.sendFileAll(file_reader, limit);
    try writer.interface.flush();
    try client.shutdown(io, .send);

    future.await(io);
    return received;
}

test "async/await returns task result" {
    const Worker = struct {
        fn doubleIt(x: i32) i32 {
            return x * 2;
        }

        fn run(io: Io) !void {
            var future = io.async(doubleIt, .{21});
            const value = future.await(io);
            try std.testing.expectEqual(@as(i32, 42), value);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "Io.Mutex lock/unlock serializes tasks" {
    const State = struct {
        mutex: Io.Mutex = .init,
        counter: u32 = 0,
    };

    const Worker = struct {
        fn bump(io: Io, s: *State) !void {
            var i: usize = 0;
            while (i < 100) : (i += 1) {
                try s.mutex.lock(io);
                s.counter += 1;
                s.mutex.unlock(io);
            }
        }

        fn run(io: Io) !void {
            var s: State = .{};
            var group: Io.Group = .init;
            group.async(io, bump, .{ io, &s });
            group.async(io, bump, .{ io, &s });
            group.async(io, bump, .{ io, &s });
            try group.await(io);
            try std.testing.expectEqual(@as(u32, 300), s.counter);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "Io.Condition wakes waiter after signal" {
    const State = struct {
        mutex: Io.Mutex = .init,
        cond: Io.Condition = .init,
        ready: bool = false,
    };

    const Worker = struct {
        fn producer(io: Io, s: *State) !void {
            try s.mutex.lock(io);
            defer s.mutex.unlock(io);
            s.ready = true;
            s.cond.signal(io);
        }

        fn consumer(io: Io, s: *State, observed: *bool) !void {
            try s.mutex.lock(io);
            defer s.mutex.unlock(io);
            while (!s.ready) try s.cond.wait(io, &s.mutex);
            observed.* = true;
        }

        fn run(io: Io) !void {
            var s: State = .{};
            var observed = false;
            var group: Io.Group = .init;
            group.async(io, consumer, .{ io, &s, &observed });
            group.async(io, producer, .{ io, &s });
            try group.await(io);
            try std.testing.expect(observed);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "Io.Semaphore limits concurrent workers" {
    const Shared = struct {
        sem: Io.Semaphore = .{ .permits = 2 },
        active: std.atomic.Value(u32) = .init(0),
        peak: std.atomic.Value(u32) = .init(0),
    };

    const Worker = struct {
        fn work(io: Io, shared: *Shared) !void {
            try shared.sem.wait(io);
            defer shared.sem.post(io);

            const current = shared.active.fetchAdd(1, .acq_rel) + 1;
            // Track peak concurrency.
            var peak = shared.peak.load(.monotonic);
            while (current > peak) {
                peak = shared.peak.cmpxchgWeak(peak, current, .acq_rel, .monotonic) orelse break;
            }
            _ = shared.active.fetchSub(1, .acq_rel);
        }

        fn run(io: Io) !void {
            var shared: Shared = .{};
            var group: Io.Group = .init;
            var i: usize = 0;
            while (i < 8) : (i += 1) {
                group.async(io, work, .{ io, &shared });
            }
            try group.await(io);
            try std.testing.expect(shared.peak.load(.acquire) <= 2);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "processExecutablePath returns a non-empty path" {
    const io = backend.io;

    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const len = try std.process.executablePath(io, &buf);
    try std.testing.expect(len > 0);
}

test "processSetCurrentPath and processSetCurrentDir move the working directory" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const sub_path = "test_io_set_current_dir";

    // Remember where we started, so the move can be undone by path even after
    // the working directory is somewhere else.
    var original_buf: [std.fs.max_path_bytes]u8 = undefined;
    const original = original_buf[0..try std.process.currentPath(io, &original_buf)];

    try dir.createDir(io, sub_path, .default_dir);

    {
        var sub = try dir.openDir(io, sub_path, .{});
        defer sub.close(io);
        errdefer std.process.setCurrentPath(io, original) catch {};

        // Once by handle, and back, then once by path, so both entry points
        // move the working directory.
        try std.process.setCurrentDir(io, sub);

        var buf: [std.fs.max_path_bytes]u8 = undefined;
        const len = try std.process.currentPath(io, &buf);
        try std.testing.expect(std.mem.endsWith(u8, buf[0..len], sub_path));
    }

    try std.process.setCurrentPath(io, original);

    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const len = try std.process.currentPath(io, &buf);
    try std.testing.expectEqualStrings(original, buf[0..len]);

    // The cwd handle names the directory we are in, so moving to it is a no-op
    // rather than an error, even where it is a sentinel and not a descriptor.
    try std.process.setCurrentDir(io, .cwd());
}

test "clockResolution reports a granularity for every clock" {
    const io = backend.io;

    for ([_]Io.Clock{ .real, .awake, .boot, .cpu_process, .cpu_thread }) |clock| {
        const res = Io.Clock.resolution(clock, io) catch |err| {
            if (err == error.ClockUnavailable) continue;
            return err;
        };
        try std.testing.expect(res.nanoseconds > 0);
    }
}

test "cpu-time clocks are monotonic" {
    const io = backend.io;

    // Note: we only assert monotonicity. We can't assert the clock advances by
    // a given amount, since some platforms (Windows) account CPU time in coarse
    // scheduler ticks that may not register a short burst at all.
    for ([_]Io.Clock{ .cpu_process, .cpu_thread }) |clock| {
        _ = Io.Clock.resolution(clock, io) catch |err| {
            if (err == error.ClockUnavailable) continue;
            return err;
        };

        const before = Io.Timestamp.now(io, clock);

        var x: u64 = 0;
        for (0..2_000_000) |i| x +%= i *% 2654435761;
        std.mem.doNotOptimizeAway(x);

        const after = Io.Timestamp.now(io, clock);
        try std.testing.expect(after.nanoseconds >= before.nanoseconds);
    }
}

test "random fills buffer with varying bytes" {
    const io = backend.io;

    var buf: [64]u8 = @splat(0);
    io.random(&buf);
    // Probabilistically asserts we actually filled the buffer.
    var nonzero: usize = 0;
    for (buf) |b| if (b != 0) {
        nonzero += 1;
    };
    try std.testing.expect(nonzero > 32);
}

test "randomSecure fills buffer with varying bytes" {
    const io = backend.io;

    var buf: [64]u8 = @splat(0);
    try io.randomSecure(&buf);
    var nonzero: usize = 0;
    for (buf) |b| if (b != 0) {
        nonzero += 1;
    };
    try std.testing.expect(nonzero > 32);
}

test "sleep is cancelable" {
    const Worker = struct {
        fn sleeper(io: Io, observed: *Io.Cancelable!void) void {
            observed.* = io.sleep(.fromSeconds(60), .awake);
        }

        fn run(io: Io) !void {
            var observed: Io.Cancelable!void = {};
            var future = io.async(sleeper, .{ io, &observed });
            try io.sleep(.fromMilliseconds(10), .awake);
            future.cancel(io);
            try std.testing.expectError(error.Canceled, observed);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "net TCP listen/connect/accept handshake" {
    const Worker = struct {
        fn connector(io: Io, address: *const Io.net.IpAddress, result: *Io.net.IpAddress.ConnectError!Io.net.Stream) void {
            result.* = Io.net.IpAddress.connect(address, io, .{ .mode = .stream });
        }

        fn run(io: Io) !void {
            var server = try Io.net.IpAddress.listen(
                &.{ .ip4 = .loopback(0) },
                io,
                .{ .reuse_address = true },
            );
            defer server.deinit(io);

            var connect_result: Io.net.IpAddress.ConnectError!Io.net.Stream = undefined;
            var future = io.async(connector, .{ io, &server.socket.address, &connect_result });
            defer future.cancel(io);

            const accepted = try server.accept(io);
            defer accepted.close(io);

            future.await(io);
            const client = try connect_result;
            defer client.close(io);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "net TCP read/write/shutdown round-trip" {
    const Worker = struct {
        fn echoer(io: Io, server: *Io.net.Server) !void {
            const peer = try server.accept(io);
            defer peer.close(io);

            var recv_buf: [256]u8 = undefined;
            var reader = peer.reader(io, &recv_buf);

            var send_buf: [256]u8 = undefined;
            var writer = peer.writer(io, &send_buf);

            // Echo until EOF.
            while (true) {
                const n = reader.interface.stream(&writer.interface, .limited(64)) catch |err| switch (err) {
                    error.EndOfStream => break,
                    else => return err,
                };
                if (n == 0) break;
                try writer.interface.flush();
            }
            try peer.shutdown(io, .send);
        }

        fn run(io: Io) !void {
            var server = try Io.net.IpAddress.listen(
                &.{ .ip4 = .loopback(0) },
                io,
                .{ .reuse_address = true },
            );
            defer server.deinit(io);

            var echo_err: anyerror!void = {};
            var future = io.async(struct {
                fn call(io2: Io, s: *Io.net.Server, out: *anyerror!void) void {
                    out.* = echoer(io2, s);
                }
            }.call, .{ io, &server, &echo_err });

            const client = try Io.net.IpAddress.connect(&server.socket.address, io, .{ .mode = .stream });
            defer client.close(io);

            var send_buf: [64]u8 = undefined;
            var writer = client.writer(io, &send_buf);
            try writer.interface.writeAll("hello ");
            try writer.interface.writeAll("world");
            try writer.interface.flush();
            try client.shutdown(io, .send);

            var recv_buf: [64]u8 = undefined;
            var reader = client.reader(io, &recv_buf);
            var out: [32]u8 = undefined;
            const got = try reader.interface.readSliceShort(&out);
            try std.testing.expectEqualStrings("hello world", out[0..got]);

            future.await(io);
            try echo_err;
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "net TCP sendFileAll sends buffered header and file range" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const Worker = struct {
        fn run(io: Io, dir: Io.Dir) !void {
            var data: [40_000]u8 = undefined;
            for (&data, 0..) |*b, i| b.* = @intCast(i % 251);
            const file = try dir.createFile(io, "sendfile", .{ .read = true });
            defer file.close(io);
            try file.writePositionalAll(io, &data, 0);
            var file_buf: [256]u8 = undefined;
            var file_reader = file.reader(io, &file_buf);
            try file_reader.seekTo(100);

            const received = try testSendFileOverTcp(io, "HDR", &file_reader, .limited(30_000));
            defer std.testing.allocator.free(received);
            try std.testing.expectEqualStrings("HDR", received[0..3]);
            try std.testing.expectEqualSlices(u8, data[100..30_100], received[3..]);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{ backend.io, tmp.dir });
    try handle.await(backend.io);
}

test "net TCP sendFileAll sends a file through an unbuffered reader" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const Worker = struct {
        fn run(io: Io, dir: Io.Dir) !void {
            var data: [40_000]u8 = undefined;
            for (&data, 0..) |*b, i| b.* = @intCast(i % 251);
            const file = try dir.createFile(io, "sendfile", .{ .read = true });
            defer file.close(io);
            try file.writePositionalAll(io, &data, 0);
            var file_reader = file.reader(io, &.{});

            const received = try testSendFileOverTcp(io, "HDR", &file_reader, .unlimited);
            defer std.testing.allocator.free(received);
            try std.testing.expectEqualStrings("HDR", received[0..3]);
            try std.testing.expectEqualSlices(u8, &data, received[3..]);
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{ backend.io, tmp.dir });
    try handle.await(backend.io);
}

test "net UDP bind assigns ephemeral port" {
    const io = backend.io;

    var socket = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer socket.close(io);

    try std.testing.expect(socket.address.ip4.port != 0);
}

test "net UDP send single datagram succeeds" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    try sender.send(io, &receiver.address, "hello");
}

test "net UDP send to an address of another family fails with AddressFamilyUnsupported" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    try std.testing.expectError(error.AddressFamilyUnsupported, sender.send(io, &.{ .ip6 = .loopback(9) }, "hello"));
}

test "net UDP sendMany delivers multiple datagrams" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    const payloads = [_][]const u8{ "one", "two", "three" };
    var messages: [payloads.len]Io.net.OutgoingMessage = undefined;
    for (&messages, payloads) |*m, p| {
        m.* = .{ .address = &receiver.address, .data_ptr = p.ptr, .data_len = p.len };
    }

    try sender.sendMany(io, &messages, .{});

    for (&messages, payloads) |m, p| {
        try std.testing.expectEqual(p.len, m.data_len);
    }
}

test "net UDP sendMany delivers more datagrams than one batch, each to its own address" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    var receivers: [2]Io.net.Socket = undefined;
    for (&receivers) |*r| r.* = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer for (&receivers) |*r| r.close(io);

    const count = 150;
    var payloads: [count][4]u8 = undefined;
    var messages: [count]Io.net.OutgoingMessage = undefined;
    for (&messages, &payloads, 0..) |*m, *p, i| {
        std.mem.writeInt(u32, p, @intCast(i), .little);
        m.* = .{ .address = &receivers[i % 2].address, .data_ptr = p, .data_len = p.len };
    }

    try sender.sendMany(io, &messages, .{});

    for (messages) |m| {
        try std.testing.expectEqual(4, m.data_len);
    }

    var buf: [16]u8 = undefined;
    for (0..count) |i| {
        const msg = try receivers[i % 2].receive(io, &buf);
        try std.testing.expectEqual(4, msg.data.len);
        try std.testing.expectEqual(i, std.mem.readInt(u32, msg.data[0..4], .little));
    }
}

test "net UDP sendMany reports an error in the middle of a batch with the count sent before it" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    // Larger than any IPv4 UDP datagram, so this one fails with EMSGSIZE.
    const bad = 70;
    var oversized: [70000]u8 = undefined;
    @memset(&oversized, 0);

    const count = 150;
    var payloads: [count][4]u8 = undefined;
    var messages: [count]Io.net.OutgoingMessage = undefined;
    for (&messages, &payloads, 0..) |*m, *p, i| {
        std.mem.writeInt(u32, p, @intCast(i), .little);
        m.* = .{ .address = &receiver.address, .data_ptr = p, .data_len = p.len };
    }
    messages[bad] = .{ .address = &receiver.address, .data_ptr = &oversized, .data_len = oversized.len };

    const err, const sent = sender.sendManyTimeout(io, &messages, .{}, .none);
    try std.testing.expectEqual(error.MessageOversize, err.?);
    try std.testing.expectEqual(bad, sent);

    var buf: [16]u8 = undefined;
    for (0..bad) |i| {
        try std.testing.expectEqual(4, messages[i].data_len);
        const msg = try receiver.receive(io, &buf);
        try std.testing.expectEqual(4, msg.data.len);
        try std.testing.expectEqual(i, std.mem.readInt(u32, msg.data[0..4], .little));
    }
}

test "net sendManyTimeout reports the count sent before a timeout" {
    const io = backend.io;

    // A stream socket whose peer never reads, so the send buffer fills up
    // after the first batches and the rest waits until the timeout.
    const address: Io.net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try address.listen(io, .{});
    defer server.deinit(io);
    const client = try server.socket.address.connect(io, .{ .mode = .stream });
    defer client.close(io);
    const conn = try server.accept(io);
    defer conn.close(io);

    var chunk: [64 * 1024]u8 = undefined;
    @memset(&chunk, 0);
    var messages: [1000]Io.net.OutgoingMessage = undefined;
    for (&messages) |*m| {
        m.* = .{ .address = &server.socket.address, .data_ptr = &chunk, .data_len = chunk.len };
    }

    const err, const sent = client.socket.sendManyTimeout(io, &messages, .{}, .{ .duration = .{
        .raw = .fromMilliseconds(100),
        .clock = .awake,
    } });
    try std.testing.expectEqual(null, err);
    try std.testing.expect(sent > 0);
    try std.testing.expect(sent < messages.len);
}

test "netLookup resolves numeric IPv4" {
    const io = backend.io;

    const host: Io.net.HostName = try .init("127.0.0.1");
    var buf: [32]Io.net.HostName.LookupResult = undefined;
    var queue: Io.Queue(Io.net.HostName.LookupResult) = .init(&buf);
    try Io.net.HostName.lookup(host, io, &queue, .{ .port = 8080 });

    var got_address = false;
    while (queue.getOneUncancelable(io)) |entry| switch (entry) {
        .address => |addr| {
            got_address = true;
            try std.testing.expectEqual(@as(u16, 8080), addr.getPort());
            try std.testing.expectEqual(Io.net.IpAddress.Family.ip4, @as(Io.net.IpAddress.Family, addr));
        },
        .canonical_name => {},
    } else |err| switch (err) {
        error.Closed => {},
    }
    try std.testing.expect(got_address);
}

test "netLookup returns canonical name when buffer provided" {
    const io = backend.io;

    // Use "localhost" rather than a numeric IP: macOS getaddrinfo skips
    // AI_CANONNAME for numeric inputs.
    const host: Io.net.HostName = try .init("localhost");
    var buf: [32]Io.net.HostName.LookupResult = undefined;
    var queue: Io.Queue(Io.net.HostName.LookupResult) = .init(&buf);
    var canon_buf: [Io.net.HostName.max_len]u8 = undefined;
    try Io.net.HostName.lookup(host, io, &queue, .{
        .port = 0,
        .canonical_name_buffer = &canon_buf,
    });

    var got_canonical = false;
    while (queue.getOneUncancelable(io)) |entry| switch (entry) {
        .address => {},
        .canonical_name => |name| {
            got_canonical = true;
            try std.testing.expect(name.bytes.len > 0);
        },
    } else |err| switch (err) {
        error.Closed => {},
    }
    try std.testing.expect(got_canonical);
}

test "file create/open/close" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_create_open_close.txt";

    var created = try dir.createFile(io, file_path, .{});
    created.close(io);

    var opened = try dir.openFile(io, file_path, .{});
    opened.close(io);
}

test "file lock/unlock and re-acquire" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_lock.txt";

    var file = try dir.createFile(io, file_path, .{});
    defer file.close(io);

    try file.lock(io, .exclusive);
    file.unlock(io);

    // Re-acquire after unlock.
    try file.lock(io, .exclusive);
    file.unlock(io);
}

test "file tryLock fails while held by another handle" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_trylock.txt";

    var a = try dir.createFile(io, file_path, .{});
    defer a.close(io);
    var b = try dir.openFile(io, file_path, .{ .mode = .read_write });
    defer b.close(io);

    // flock is keyed on the open file description, so two separate opens of the
    // same file contend even within one process.
    try std.testing.expect(try a.tryLock(io, .exclusive));
    try std.testing.expect(!try b.tryLock(io, .exclusive));
    a.unlock(io);
    try std.testing.expect(try b.tryLock(io, .exclusive));
    b.unlock(io);
}

test "file lock blocks until holder releases" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_lock_blocks.txt";

    var holder = try dir.createFile(io, file_path, .{});
    defer holder.close(io);
    var waiter = try dir.openFile(io, file_path, .{ .mode = .read_write });
    defer waiter.close(io);

    try holder.lock(io, .exclusive);

    const S = struct {
        fn releaser(io_: Io, h: *Io.File) void {
            io_.sleep(.fromMilliseconds(30), .awake) catch {};
            h.unlock(io_);
        }
    };
    var future = io.async(S.releaser, .{ io, &holder });
    defer future.cancel(io);

    // Blocks via the backoff loop until the releaser unlocks ~30ms later.
    try waiter.lock(io, .exclusive);
    waiter.unlock(io);
}

test "file downgradeLock exclusive to shared" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_downgrade.txt";

    var a = try dir.createFile(io, file_path, .{});
    defer a.close(io);
    var b = try dir.openFile(io, file_path, .{ .mode = .read_write });
    defer b.close(io);

    try a.lock(io, .exclusive);
    // While a holds exclusive, b cannot even take a shared lock.
    try std.testing.expect(!try b.tryLock(io, .shared));

    try a.downgradeLock(io);
    // After downgrade, b can share but still cannot take exclusive.
    try std.testing.expect(try b.tryLock(io, .shared));
    try std.testing.expect(!try b.tryLock(io, .exclusive));
    b.unlock(io);
    a.unlock(io);
}

test "createFile lock option blocks a second nonblocking lock" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_open_lock.txt";

    // Create the file already holding an exclusive lock.
    var a = try dir.createFile(io, file_path, .{ .lock = .exclusive });
    defer a.close(io);

    // A second open requesting a non-blocking exclusive lock cannot get it and
    // fails the open with WouldBlock (the fd is closed on the way out).
    try std.testing.expectError(error.WouldBlock, dir.openFile(io, file_path, .{
        .mode = .read_write,
        .lock = .exclusive,
        .lock_nonblocking = true,
    }));
}

test "file open returns FileNotFound for missing file" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    try std.testing.expectError(
        error.FileNotFound,
        dir.openFile(io, "definitely-not-a-real-file-xyz123.txt", .{}),
    );
}

test "file positional read/write round-trip" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_positional_rw.txt";

    var file = try dir.createFile(io, file_path, .{ .read = true });
    defer file.close(io);

    try std.testing.expectEqual(5, try file.writePositional(io, &.{"HELLO"}, 0));
    try std.testing.expectEqual(5, try file.writePositional(io, &.{"WORLD"}, 10));

    var buf: [5]u8 = undefined;
    try std.testing.expectEqual(5, try file.readPositional(io, &.{&buf}, 0));
    try std.testing.expectEqualStrings("HELLO", &buf);
    try std.testing.expectEqual(5, try file.readPositional(io, &.{&buf}, 10));
    try std.testing.expectEqualStrings("WORLD", &buf);
}

test "file streaming read advances position and reports EOF" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_read_streaming.txt";

    var file = try dir.createFile(io, file_path, .{ .read = true });
    defer file.close(io);

    try std.testing.expectEqual(10, try file.writePositional(io, &.{"HELLOWORLD"}, 0));

    var buf1: [5]u8 = undefined;
    try std.testing.expectEqual(5, try file.readStreaming(io, &.{&buf1}));
    try std.testing.expectEqualStrings("HELLO", &buf1);

    var buf2: [5]u8 = undefined;
    try std.testing.expectEqual(5, try file.readStreaming(io, &.{&buf2}));
    try std.testing.expectEqualStrings("WORLD", &buf2);

    var buf3: [5]u8 = undefined;
    try std.testing.expectError(error.EndOfStream, file.readStreaming(io, &.{&buf3}));
}

test "file streaming write advances position and appends" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_write_streaming.txt";

    var file = try dir.createFile(io, file_path, .{ .read = true });
    defer file.close(io);

    try std.testing.expectEqual(5, try file.writeStreaming(io, "HELLO", &.{}, 1));

    // A vectored write may be short (the IOCP backend writes one buffer per
    // op), so the vectored part goes through the Writer, which writes the rest.
    var write_buffer: [4]u8 = undefined;
    var writer = file.writerStreaming(io, &write_buffer);
    try writer.interface.writeAll(" WORLD");
    try writer.interface.splatByteAll('!', 3);
    try writer.interface.flush();

    try std.testing.expectEqual(14, try file.length(io));

    var buf: [14]u8 = undefined;
    try std.testing.expectEqual(14, try file.readPositional(io, &.{&buf}, 0));
    try std.testing.expectEqualStrings("HELLO WORLD!!!", &buf);
}

test "file seek moves the streaming position" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_seek.txt";

    var file = try dir.createFile(io, file_path, .{ .read = true });
    defer file.close(io);

    try std.testing.expectEqual(10, try file.writePositional(io, &.{"HELLOWORLD"}, 0));

    var buf: [5]u8 = undefined;
    try io.vtable.fileSeekTo(io.userdata, file, 5);
    try std.testing.expectEqual(5, try file.readStreaming(io, &.{&buf}));
    try std.testing.expectEqualStrings("WORLD", &buf);

    // The read above left the position at the end of the file.
    try io.vtable.fileSeekBy(io.userdata, file, -10);
    try std.testing.expectEqual(5, try file.readStreaming(io, &.{&buf}));
    try std.testing.expectEqualStrings("HELLO", &buf);

    // No signed file offset can represent this, so it is not a position the
    // file can be moved to.
    try std.testing.expectError(error.Unseekable, io.vtable.fileSeekTo(io.userdata, file, std.math.maxInt(u64)));

    // Seeking before the start of the file leaves the position untouched.
    try io.vtable.fileSeekTo(io.userdata, file, 0);
    try std.testing.expectError(error.Unseekable, io.vtable.fileSeekBy(io.userdata, file, -1));
    try std.testing.expectEqual(5, try file.readStreaming(io, &.{&buf}));
    try std.testing.expectEqualStrings("HELLO", &buf);
}

test "file length/sync/setLength" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_length_sync.txt";

    var file = try dir.createFile(io, file_path, .{ .read = true });
    defer file.close(io);

    try std.testing.expectEqual(0, try file.length(io));

    _ = try file.writePositional(io, &.{"1234567890"}, 0);
    try std.testing.expectEqual(10, try file.length(io));

    try file.sync(io);

    try file.setLength(io, 4);
    try std.testing.expectEqual(4, try file.length(io));

    try file.setLength(io, 20);
    try std.testing.expectEqual(20, try file.length(io));
}

test "file/dir stat and dir statFile" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_stat.txt";

    var file = try dir.createFile(io, file_path, .{ .read = true });
    defer file.close(io);

    _ = try file.writePositional(io, &.{"hello"}, 0);

    const file_stat = try file.stat(io);
    try std.testing.expectEqual(Io.File.Kind.file, file_stat.kind);
    try std.testing.expectEqual(@as(u64, 5), file_stat.size);

    const at_stat = try dir.statFile(io, file_path, .{});
    try std.testing.expectEqual(Io.File.Kind.file, at_stat.kind);
    try std.testing.expectEqual(@as(u64, 5), at_stat.size);
    try std.testing.expectEqual(file_stat.inode, at_stat.inode);

    const dir_path = "test_io_stat_dir";
    try dir.createDir(io, dir_path, .default_dir);
    var sub_dir = try dir.openDir(io, dir_path, .{});
    defer sub_dir.close(io);
    const dir_stat = try sub_dir.stat(io);
    try std.testing.expectEqual(Io.File.Kind.directory, dir_stat.kind);
}

test "dir symLink and readLink" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const target = "test_io_symlink_target.txt";
    const link = "test_io_symlink_link";

    var file = try dir.createFile(io, target, .{});
    file.close(io);

    try dir.symLink(io, target, link, .{});

    var buffer: [256]u8 = undefined;
    const n = try dir.readLink(io, link, &buffer);
    try std.testing.expectEqualStrings(target, buffer[0..n]);
}

test "dir statFile follow_symlinks" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const target = "test_io_stat_symlink_target.txt";
    const link = "test_io_stat_symlink_link";

    var file = try dir.createFile(io, target, .{});
    file.close(io);

    try dir.symLink(io, target, link, .{});

    const followed = try dir.statFile(io, link, .{ .follow_symlinks = true });
    try std.testing.expectEqual(Io.File.Kind.file, followed.kind);

    const not_followed = try dir.statFile(io, link, .{ .follow_symlinks = false });
    try std.testing.expectEqual(Io.File.Kind.sym_link, not_followed.kind);
}

test "dir hardLink" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const original = "test_io_hardlink_original.txt";
    const link = "test_io_hardlink_link.txt";

    var file = try dir.createFile(io, original, .{});
    _ = try file.writePositional(io, &.{"linked"}, 0);
    file.close(io);

    try Io.Dir.hardLink(dir, original, dir, link, io, .{});

    var opened = try dir.openFile(io, link, .{});
    defer opened.close(io);
    var buf: [16]u8 = undefined;
    const n = try opened.readPositional(io, &.{&buf}, 0);
    try std.testing.expectEqualStrings("linked", buf[0..n]);
}

test "dir access" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_access.txt";

    var file = try dir.createFile(io, file_path, .{});
    file.close(io);

    try dir.access(io, file_path, .{ .read = true });
    try dir.access(io, file_path, .{ .write = true });
    try std.testing.expectError(error.FileNotFound, dir.access(io, "nonexistent_io_access_xyz.txt", .{ .read = true }));
}

test "dir rename" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const old_path = "test_io_rename_old.txt";
    const new_path = "test_io_rename_new.txt";

    var file = try dir.createFile(io, old_path, .{});
    file.close(io);

    try dir.rename(old_path, dir, new_path, io);
    try std.testing.expectError(error.FileNotFound, dir.openFile(io, old_path, .{}));
    var moved = try dir.openFile(io, new_path, .{});
    moved.close(io);

    try std.testing.expectError(error.FileNotFound, dir.rename(old_path, dir, new_path, io));
}

test "dir renamePreserve" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const old_path = "test_io_rename_preserve_old.txt";
    const new_path = "test_io_rename_preserve_new.txt";

    var file = try dir.createFile(io, old_path, .{});
    file.close(io);

    // Rename to a free path — should succeed.
    try dir.renamePreserve(old_path, dir, new_path, io);
    try std.testing.expectError(error.FileNotFound, dir.openFile(io, old_path, .{}));
    var moved = try dir.openFile(io, new_path, .{});
    moved.close(io);

    // Rename onto an existing destination — should fail.
    var file2 = try dir.createFile(io, old_path, .{});
    file2.close(io);
    try std.testing.expectError(error.PathAlreadyExists, dir.renamePreserve(old_path, dir, new_path, io));
}

test "dir create/delete" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dir_path = "test_io_dir_create_delete";

    try dir.createDir(io, dir_path, .default_dir);
    try std.testing.expectError(error.PathAlreadyExists, dir.createDir(io, dir_path, .default_dir));
    try dir.deleteDir(io, dir_path);
    try std.testing.expectError(error.FileNotFound, dir.deleteDir(io, dir_path));
}

test "deleteFile on a directory returns IsDir" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dir_path = "test_io_deletefile_on_dir";

    try dir.createDir(io, dir_path, .default_dir);
    try std.testing.expectError(error.IsDir, dir.deleteFile(io, dir_path));
}

test "openDir on a file returns NotDir" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_opendir_on_file";

    var file = try dir.createFile(io, file_path, .{});
    file.close(io);

    try std.testing.expectError(error.NotDir, dir.openDir(io, file_path, .{}));
    try std.testing.expectError(error.NotDir, dir.openDir(io, file_path, .{ .iterate = true }));
}

test "dir createDirPath creates nested directories" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const sep = Io.Dir.path.sep_str;
    const nested_path = "test_io_createDirPath" ++ sep ++ "a" ++ sep ++ "b" ++ sep ++ "c";
    const base_path = "test_io_createDirPath";

    // Clean up from previous failed runs.
    dir.deleteDir(io, "test_io_createDirPath" ++ sep ++ "a" ++ sep ++ "b" ++ sep ++ "c") catch {};
    dir.deleteDir(io, "test_io_createDirPath" ++ sep ++ "a" ++ sep ++ "b") catch {};
    dir.deleteDir(io, "test_io_createDirPath" ++ sep ++ "a") catch {};
    dir.deleteDir(io, base_path) catch {};

    defer {
        dir.deleteDir(io, "test_io_createDirPath" ++ sep ++ "a" ++ sep ++ "b" ++ sep ++ "c") catch {};
        dir.deleteDir(io, "test_io_createDirPath" ++ sep ++ "a" ++ sep ++ "b") catch {};
        dir.deleteDir(io, "test_io_createDirPath" ++ sep ++ "a") catch {};
        dir.deleteDir(io, base_path) catch {};
    }

    // Create nested path from scratch.
    const status = try dir.createDirPathStatus(io, nested_path, .default_dir);
    try std.testing.expectEqual(Io.Dir.CreatePathStatus.created, status);

    // Verify it exists.
    var sub = try dir.openDir(io, nested_path, .{});
    sub.close(io);

    // Creating again should return .existed.
    const status2 = try dir.createDirPathStatus(io, nested_path, .default_dir);
    try std.testing.expectEqual(Io.Dir.CreatePathStatus.existed, status2);
}

test "dir createDirPath with a dot-prefixed path" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const sep = Io.Dir.path.sep_str;
    // The component iterator yields "." as its own component, so this is also
    // the path zio itself asks the OS to create. Regression test for #714.
    const nested_path = "." ++ sep ++ "test_io_dot_path" ++ sep ++ "admin";

    defer {
        dir.deleteDir(io, nested_path) catch {};
        dir.deleteDir(io, "test_io_dot_path") catch {};
    }

    try std.testing.expectEqual(Io.Dir.CreatePathStatus.created, try dir.createDirPathStatus(io, nested_path, .default_dir));
    try std.testing.expectEqual(Io.Dir.CreatePathStatus.existed, try dir.createDirPathStatus(io, nested_path, .default_dir));

    var sub = try dir.openDir(io, nested_path, .{});
    sub.close(io);
}

test "dir createDirPathOpen creates and opens" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const sep = Io.Dir.path.sep_str;
    const nested_path = "test_io_createDirPathOpen" ++ sep ++ "x" ++ sep ++ "y";
    const base_path = "test_io_createDirPathOpen";

    // Clean up from previous failed runs.
    dir.deleteDir(io, "test_io_createDirPathOpen" ++ sep ++ "x" ++ sep ++ "y") catch {};
    dir.deleteDir(io, "test_io_createDirPathOpen" ++ sep ++ "x") catch {};
    dir.deleteDir(io, base_path) catch {};

    defer {
        dir.deleteDir(io, "test_io_createDirPathOpen" ++ sep ++ "x" ++ sep ++ "y") catch {};
        dir.deleteDir(io, "test_io_createDirPathOpen" ++ sep ++ "x") catch {};
        dir.deleteDir(io, base_path) catch {};
    }

    // Create and open nested path.
    var sub = try dir.createDirPathOpen(io, nested_path, .{});
    sub.close(io);

    // Should be able to open it again.
    var sub2 = try dir.openDir(io, nested_path, .{});
    sub2.close(io);
}

test "dir open/close from a thread that is not a task" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dir_path = "sub";
    try dir.createDir(io, dir_path, .default_dir);

    // A plain OS thread runs no task, so operations it submits through `io`
    // take the blocking path. `Io.Dir.close` batches its handles into a gather
    // group, which that path has to accept the same way it does file and
    // socket close batches.
    const Worker = struct {
        fn run(worker_io: Io, parent: Io.Dir, path: []const u8, err_out: *?anyerror) void {
            const sub = parent.openDir(worker_io, path, .{}) catch |err| {
                err_out.* = err;
                return;
            };
            sub.close(worker_io);
        }
    };

    var worker_err: ?anyerror = null;
    const thread = try std.Thread.spawn(.{}, Worker.run, .{ io, dir, dir_path, &worker_err });
    thread.join();
    if (worker_err) |err| return err;
}

test "dir iterate over files" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dir_path = "test_io_dir_iterate";
    // Clean up from previous failed runs.
    dir.deleteDir(io, dir_path) catch {};

    try dir.createDir(io, dir_path, .default_dir);

    // Create a few files in the directory.
    {
        var sub = try dir.openDir(io, dir_path, .{ .iterate = true });
        defer sub.close(io);

        const file_names = [_][]const u8{ "a.txt", "b.txt", "c.txt" };
        for (file_names) |name| {
            var f = try sub.createFile(io, name, .{});
            f.close(io);
        }
        defer for (file_names) |name| sub.deleteFile(io, name) catch {};

        var it = sub.iterate();
        var found: usize = 0;
        var all_entries: [64]Io.Dir.Entry = undefined;
        while (try it.next(io)) |entry| {
            if (found >= all_entries.len) break;
            all_entries[found] = entry;
            found += 1;
        }
        try std.testing.expectEqual(3, found);
        for (all_entries[0..found]) |entry| {
            try std.testing.expect(entry.kind == .file);
            try std.testing.expect(std.mem.eql(u8, entry.name, "a.txt") or
                std.mem.eql(u8, entry.name, "b.txt") or
                std.mem.eql(u8, entry.name, "c.txt"));
        }
    }
    // sub's deferred cleanup (file deletion + close) has now run.
    try dir.deleteDir(io, dir_path);
}

test "dir read error does not rewind the reader" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dir_path = "test_io_dir_read_error";

    try dir.createDir(io, dir_path, .default_dir);
    var sub = try dir.openDir(io, dir_path, .{ .iterate = true });
    defer sub.close(io);

    var file = try sub.createFile(io, "a.txt", .{});
    file.close(io);

    var buffer: [Io.Dir.Reader.min_buffer_len]u8 align(@alignOf(usize)) = undefined;
    var reader: Io.Dir.Reader = .init(sub, &buffer);
    var entries: [1]Io.Dir.Entry = undefined;
    try std.testing.expectEqual(1, try reader.read(io, &entries));

    const Canceled = struct {
        fn read(inner_io: Io, r: *Io.Dir.Reader, result: *Io.Dir.Reader.Error!usize) void {
            inner_io.sleep(.fromSeconds(60), .awake) catch {};
            inner_io.recancel();
            var buf: [1]Io.Dir.Entry = undefined;
            result.* = r.read(inner_io, &buf);
        }
    };
    var result: Io.Dir.Reader.Error!usize = 0;
    var future = io.async(Canceled.read, .{ io, &reader, &result });
    try io.sleep(.fromMilliseconds(10), .awake);
    future.cancel(io);
    try std.testing.expectError(error.Canceled, result);

    try std.testing.expectEqual(0, try reader.read(io, &entries));
}

test "dir iterate empty directory" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dir_path = "test_io_dir_iterate_empty";

    try dir.createDir(io, dir_path, .default_dir);

    var sub = try dir.openDir(io, dir_path, .{ .iterate = true });
    defer sub.close(io);

    var it = sub.iterate();
    var found2: usize = 0;
    var all_entries2: [64]Io.Dir.Entry = undefined;
    while (try it.next(io)) |entry| {
        if (found2 >= all_entries2.len) break;
        all_entries2[found2] = entry;
        found2 += 1;
    }
    try std.testing.expectEqual(0, found2);
}

test "file setPermissions" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_set_permissions.txt";

    var file = try dir.createFile(io, file_path, .{});
    defer file.close(io);

    try file.setPermissions(io, .fromMode(0o444));
    try file.setPermissions(io, .fromMode(0o644));
}

test "file setOwner accepts null uid/gid as no-op" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_file_set_owner.txt";

    var file = try dir.createFile(io, file_path, .{});
    defer file.close(io);

    try file.setOwner(io, null, null);
}

test "dir setFilePermissions" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_dir_set_file_permissions.txt";

    var file = try dir.createFile(io, file_path, .{});
    file.close(io);

    try dir.setFilePermissions(io, file_path, .fromMode(0o444), .{});
    try dir.setFilePermissions(io, file_path, .fromMode(0o644), .{});
}

test "group runs spawned tasks to completion" {
    const Worker = struct {
        fn bump(counter: *std.atomic.Value(u32)) void {
            _ = counter.fetchAdd(1, .acq_rel);
        }

        fn run(io: Io) !void {
            var counter: std.atomic.Value(u32) = .init(0);
            var group: Io.Group = .init;
            group.async(io, bump, .{&counter});
            group.async(io, bump, .{&counter});
            group.async(io, bump, .{&counter});
            try group.await(io);
            try std.testing.expectEqual(@as(u32, 3), counter.load(.acquire));
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "operateTimeout net_receive succeeds when data is ready" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);
    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    try sender.send(io, &receiver.address, "hello");

    var msg: Io.net.IncomingMessage = .init;
    var buf: [16]u8 = undefined;
    const result = try io.operateTimeout(.{ .net_receive = .{
        .socket_handle = receiver.handle,
        .message_buffer = (&msg)[0..1],
        .data_buffer = &buf,
        .flags = .{},
    } }, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });
    const err, const n = result.net_receive;
    try std.testing.expectEqual(null, err);
    try std.testing.expectEqual(1, n);
    try std.testing.expectEqualStrings("hello", msg.data);
}

test "receiveManyTimeout stops when the data buffer is full" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);
    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    try sender.send(io, &receiver.address, "aaa");
    try sender.send(io, &receiver.address, "bbb");
    try sender.send(io, &receiver.address, "ccc");

    // 6-byte buffer, 2 message slots: each slot gets 3 bytes, enough for
    // exactly two datagrams. The third stays queued.
    var messages: [2]Io.net.IncomingMessage = @splat(.init);
    var buf: [6]u8 = undefined;
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } };
    const err, const n = receiver.receiveManyTimeout(io, &messages, &buf, .{}, timeout);
    try std.testing.expectEqual(null, err);
    try std.testing.expect(n >= 1);
    try std.testing.expectEqualStrings("aaa", messages[0].data);

    // The remaining datagram(s) are still in the queue.
    const err2, const n2 = receiver.receiveManyTimeout(io, &messages, &buf, .{}, timeout);
    try std.testing.expectEqual(null, err2);
    try std.testing.expect(n2 >= 1);
}

test "operateTimeout net_receive times out when no data arrives" {
    const io = backend.io;

    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    var msg: Io.net.IncomingMessage = .init;
    var buf: [16]u8 = undefined;
    try std.testing.expectError(error.Timeout, io.operateTimeout(.{ .net_receive = .{
        .socket_handle = receiver.handle,
        .message_buffer = (&msg)[0..1],
        .data_buffer = &buf,
        .flags = .{},
    } }, .{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } }));
}

test "batch awaitAsync executes operations linearly" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const file_path = "test_io_batch.txt";

    var file = try dir.createFile(io, file_path, .{ .read = true });
    defer file.close(io);

    // Write some data
    const data = "hello batch";
    _ = try file.writePositional(io, &.{data}, 0);

    // Use batch to read it back
    var read_buf: [32]u8 = undefined;
    var storage: [1]Io.Operation.Storage = undefined;
    var batch = Io.Batch.init(&storage);
    _ = batch.add(.{ .file_read_streaming = .{ .file = file, .data = &.{&read_buf} } });

    try batch.awaitAsync(io);

    const completion = batch.next().?;
    try std.testing.expectEqual(@as(u32, 0), completion.index);
    const n = try completion.result.file_read_streaming;
    try std.testing.expectEqualStrings(data, read_buf[0..n]);
}

test "batch awaitConcurrent with empty batch returns immediately" {
    const io = backend.io;

    var storage: [1]Io.Operation.Storage = undefined;
    var batch = Io.Batch.init(&storage);

    // Empty batch should return immediately without error
    try batch.awaitConcurrent(io, .{ .none = {} });
}

test "createFileAtomic link" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dest_path = "test_io_atomic_file.txt";

    var af = try dir.createFileAtomic(io, dest_path, .{});
    defer af.deinit(io);

    _ = try af.file.writePositional(io, &.{"hello atomic"}, 0);

    try af.link(io);

    const content = try dir.readFileAlloc(io, dest_path, std.testing.allocator, .unlimited);
    defer std.testing.allocator.free(content);
    try std.testing.expectEqualStrings("hello atomic", content);
}

test "createFileAtomic replace" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dest_path = "test_io_atomic_replace.txt";

    // Create initial file.
    var f = try dir.createFile(io, dest_path, .{});
    _ = try f.writePositional(io, &.{"original"}, 0);
    f.close(io);

    // Replace atomically.
    var af = try dir.createFileAtomic(io, dest_path, .{ .replace = true });
    defer af.deinit(io);

    _ = try af.file.writePositional(io, &.{"replaced"}, 0);

    try af.replace(io);

    const content = try dir.readFileAlloc(io, dest_path, std.testing.allocator, .unlimited);
    defer std.testing.allocator.free(content);
    try std.testing.expectEqualStrings("replaced", content);
}

test "createFileAtomic with make_path" {
    const io = backend.io;
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();

    const dir = tmp.dir;
    const dest_path = "test_io_atomic_nested/subdir/file.txt";
    defer {
        dir.deleteFile(io, dest_path) catch {};
        dir.deleteDir(io, "test_io_atomic_nested/subdir") catch {};
        dir.deleteDir(io, "test_io_atomic_nested") catch {};
    }

    // Clean up from previous runs.
    dir.deleteFile(io, dest_path) catch {};
    dir.deleteDir(io, "test_io_atomic_nested/subdir") catch {};
    dir.deleteDir(io, "test_io_atomic_nested") catch {};

    var af = try dir.createFileAtomic(io, dest_path, .{ .make_path = true });
    defer af.deinit(io);

    _ = try af.file.writePositional(io, &.{"nested atomic"}, 0);

    try af.link(io);

    const content = try dir.readFileAlloc(io, dest_path, std.testing.allocator, .unlimited);
    defer std.testing.allocator.free(content);
    try std.testing.expectEqualStrings("nested atomic", content);
}

test "batch awaitConcurrent with two net_receive operations" {
    const io = backend.io;

    // Create two UDP sockets
    var sock1 = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sock1.close(io);
    var sock2 = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sock2.close(io);

    // Create a sender socket
    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    // Send data to both sockets
    try sender.send(io, &sock1.address, "hello1");
    try sender.send(io, &sock2.address, "hello2");

    // Set up batch with receive operations for both sockets
    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);

    var msg1: Io.net.IncomingMessage = .init;
    var buf1: [16]u8 = undefined;
    _ = batch.add(.{ .net_receive = .{
        .socket_handle = sock1.handle,
        .message_buffer = (&msg1)[0..1],
        .data_buffer = &buf1,
        .flags = .{},
    } });

    var msg2: Io.net.IncomingMessage = .init;
    var buf2: [16]u8 = undefined;
    _ = batch.add(.{ .net_receive = .{
        .socket_handle = sock2.handle,
        .message_buffer = (&msg2)[0..1],
        .data_buffer = &buf2,
        .flags = .{},
    } });

    // Wait for at least one completion
    try batch.awaitConcurrent(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });

    // Get first completion
    const completion1 = batch.next();
    try std.testing.expect(completion1 != null);
    const err1, const n1 = completion1.?.result.net_receive;
    try std.testing.expectEqual(null, err1);
    try std.testing.expectEqual(1, n1);

    // Wait for second completion
    try batch.awaitConcurrent(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });

    // Get second completion
    const completion2 = batch.next();
    try std.testing.expect(completion2 != null);
    const err2, const n2 = completion2.?.result.net_receive;
    try std.testing.expectEqual(null, err2);
    try std.testing.expectEqual(1, n2);

    // Verify both messages received (order may vary)
    const received1 = msg1.data;
    const received2 = msg2.data;
    try std.testing.expect(
        (std.mem.eql(u8, received1, "hello1") and std.mem.eql(u8, received2, "hello2")) or
            (std.mem.eql(u8, received1, "hello2") and std.mem.eql(u8, received2, "hello1")),
    );

    // Clean up
    batch.cancel(io);
}

test "batch awaitConcurrent with a net_send operation" {
    const io = backend.io;

    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);
    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    var storage: [1]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);

    // The destination comes from the message, so this also pins that the batch
    // path copies the address into its own storage: the op holds a pointer to
    // it for as long as the send is in flight.
    const payload = "batched";
    var out: [1]Io.net.OutgoingMessage = .{.{
        .address = &receiver.address,
        .data_ptr = payload,
        .data_len = payload.len,
        .control = &.{},
    }};
    _ = batch.add(.{ .net_send = .{
        .socket_handle = sender.handle,
        .messages = &out,
        .flags = .{},
    } });

    try batch.awaitConcurrent(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });

    const completion = batch.next();
    try std.testing.expect(completion != null);
    const err, const n = completion.?.result.net_send;
    try std.testing.expectEqual(null, err);
    // One completion is one sendmsg, so exactly one message goes out.
    try std.testing.expectEqual(1, n);

    // Bounded, so a send that goes to the wrong address fails here instead of
    // parking the suite forever.
    var msg: Io.net.IncomingMessage = .init;
    var buf: [32]u8 = undefined;
    const received = try io.operateTimeout(.{ .net_receive = .{
        .socket_handle = receiver.handle,
        .message_buffer = (&msg)[0..1],
        .data_buffer = &buf,
        .flags = .{},
    } }, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });
    const recv_err, _ = received.net_receive;
    try std.testing.expectEqual(null, recv_err);
    try std.testing.expectEqualStrings(payload, msg.data);

    batch.cancel(io);
}

test "batch awaitConcurrent with a net_write operation" {
    const expected = "head:midababab";

    const Worker = struct {
        fn sink(io: Io, server: *Io.net.Server, out: *anyerror!void) void {
            out.* = collect(io, server);
        }

        fn collect(io: Io, server: *Io.net.Server) !void {
            const peer = try server.accept(io);
            defer peer.close(io);

            var recv_buf: [64]u8 = undefined;
            var reader = peer.reader(io, &recv_buf);
            var got: [64]u8 = undefined;
            const n = try reader.interface.readSliceShort(&got);
            try std.testing.expectEqualStrings(expected, got[0..n]);
        }

        fn run(io: Io) !void {
            var server = try Io.net.IpAddress.listen(&.{ .ip4 = .loopback(0) }, io, .{});
            defer server.deinit(io);

            var sink_err: anyerror!void = {};
            var future = io.async(sink, .{ io, &server, &sink_err });
            defer future.cancel(io);

            const client = try Io.net.IpAddress.connect(&server.socket.address, io, .{ .mode = .stream });
            defer client.close(io);

            var storage: [1]Io.Operation.Storage = undefined;
            var batch: Io.Batch = .init(&storage);

            // header + data + splat, so the batch path's own fillBuf and
            // splat_buf are what assemble the iovecs.
            const data: []const []const u8 = &.{ "mid", "ab" };
            _ = batch.add(.{ .net_write = .{
                .socket_handle = client.socket.handle,
                .header = "head:",
                .data = data,
                .splat = 3,
            } });

            try batch.awaitConcurrent(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });

            const completion = batch.next();
            try std.testing.expect(completion != null);
            const written = try completion.?.result.net_write;
            try std.testing.expectEqual(expected.len, written);

            batch.cancel(io);
            try client.shutdown(io, .send);

            future.await(io);
            try sink_err;
        }
    };

    var handle = try backend.io.concurrent(Worker.run, .{backend.io});
    try handle.await(backend.io);
}

test "batch awaitConcurrent times out when no data arrives" {
    const io = backend.io;

    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    var storage: [1]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);

    var msg: Io.net.IncomingMessage = .init;
    var buf: [16]u8 = undefined;
    _ = batch.add(.{ .net_receive = .{
        .socket_handle = receiver.handle,
        .message_buffer = (&msg)[0..1],
        .data_buffer = &buf,
        .flags = .{},
    } });

    // Should timeout since no data arrives
    try std.testing.expectError(error.Timeout, batch.awaitConcurrent(io, .{ .duration = .{ .raw = .fromMilliseconds(50), .clock = .awake } }));
}

test "operateTimeout net_receive with trunc clamps a datagram larger than the buffer" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);
    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    const payload: [200]u8 = @splat('x');
    try sender.send(io, &receiver.address, &payload);

    var msg: Io.net.IncomingMessage = .init;
    var buf: [100]u8 = undefined;
    const result = try io.operateTimeout(.{ .net_receive = .{
        .socket_handle = receiver.handle,
        .message_buffer = (&msg)[0..1],
        .data_buffer = &buf,
        .flags = .{ .trunc = true },
    } }, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });
    const err, const n = result.net_receive;
    try std.testing.expectEqual(null, err);
    try std.testing.expectEqual(1, n);
    try std.testing.expectEqual(buf.len, msg.data.len);
    try std.testing.expect(msg.flags.trunc);
}

test "batch net_receive with trunc clamps a datagram larger than the buffer" {
    const io = backend.io;

    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);
    var receiver = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer receiver.close(io);

    const payload: [200]u8 = @splat('x');
    try sender.send(io, &receiver.address, &payload);

    var storage: [1]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);

    var msg: Io.net.IncomingMessage = .init;
    var buf: [100]u8 = undefined;
    _ = batch.add(.{ .net_receive = .{
        .socket_handle = receiver.handle,
        .message_buffer = (&msg)[0..1],
        .data_buffer = &buf,
        .flags = .{ .trunc = true },
    } });

    try batch.awaitConcurrent(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });
    const completion = batch.next() orelse return error.TestUnexpectedResult;
    const err, const n = completion.result.net_receive;
    try std.testing.expectEqual(null, err);
    try std.testing.expectEqual(1, n);
    try std.testing.expectEqual(buf.len, msg.data.len);
    try std.testing.expect(msg.flags.trunc);
}

test "batch cancel does not report canceled operations" {
    const io = backend.io;

    var sock1 = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sock1.close(io);
    var sock2 = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sock2.close(io);
    var sender = try Io.net.IpAddress.bind(&.{ .ip4 = .loopback(0) }, io, .{ .mode = .dgram });
    defer sender.close(io);

    var storage: [2]Io.Operation.Storage = undefined;
    var batch: Io.Batch = .init(&storage);
    defer batch.cancel(io);

    var msg1: Io.net.IncomingMessage = .init;
    var buf1: [16]u8 = undefined;
    var msg2: Io.net.IncomingMessage = .init;
    var buf2: [16]u8 = undefined;

    for (0..2) |_| {
        batch.addAt(0, .{ .net_receive = .{
            .socket_handle = sock1.handle,
            .message_buffer = (&msg1)[0..1],
            .data_buffer = &buf1,
            .flags = .{},
        } });
        batch.addAt(1, .{ .net_receive = .{
            .socket_handle = sock2.handle,
            .message_buffer = (&msg2)[0..1],
            .data_buffer = &buf2,
            .flags = .{},
        } });

        // Only the first socket gets data
        try sender.send(io, &sock1.address, "hello");
        try batch.awaitConcurrent(io, .{ .duration = .{ .raw = .fromSeconds(1), .clock = .awake } });

        const completion = batch.next().?;
        try std.testing.expectEqual(0, completion.index);
        const err, const n = completion.result.net_receive;
        try std.testing.expectEqual(null, err);
        try std.testing.expectEqual(1, n);
        try std.testing.expectEqualStrings("hello", msg1.data);

        // The second operation is canceled, so it must not show up, and both
        // slots must be available to `addAt` again
        batch.cancel(io);
        try std.testing.expect(batch.next() == null);
    }
}
