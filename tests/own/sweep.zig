//! Cancels a program at every single call it makes to its `Io`, and lets its
//! allocations fail one after the other. It must report the error, and leave
//! nothing behind.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const testing = std.testing;
const zio = @import("zio");
const backend = @import("backend");
const forward = backend.forward;
const Fiber = zio.Runtime.Scheduler.Fiber;

/// Counts the calls of all tasks, and cancels `target` at one of them.
const Injector = struct {
    var calls: u32 = 0;
    var cancel_at: u32 = 0;
    var target: ?*Fiber = null;
    /// The target was still running at the time of the request.
    var requested: bool = false;
    /// Which call reported it to the target.
    var delivered_by: []const u8 = "";
    var moment: Moment = undefined;

    const Moment = enum { before_the_call, during_the_call };

    const vtable = forward.table(@This());
    const io: Io = .{ .userdata = backend.io.userdata, .vtable = &vtable };

    pub fn call(comptime name: []const u8, args: anytype) forward.Result(name) {
        // Threads of `Io.Threaded` do not come through here.
        const scheduler = backend.runtime.current();
        const call_index = @atomicRmw(u32, &calls, .Add, 1, .monotonic) + 1;
        if (call_index == cancel_at) if (target) |fiber| switch (moment) {
            .before_the_call => {
                requested = true;
                scheduler.requestCancel(fiber);
            },
            .during_the_call => {
                // Runs as soon as the call parks.
                var future = backend.io.concurrent(cancelTarget, .{}) catch unreachable;
                defer future.await(backend.io);
                return forwardCall(name, args);
            },
        };
        return forwardCall(name, args);
    }

    fn forwardCall(comptime name: []const u8, args: anytype) forward.Result(name) {
        const caller = backend.runtime.current().current;
        const result = @call(.auto, @field(backend.io.vtable, name), args);
        if (@typeInfo(@TypeOf(result)) == .error_union) if (result) |_| {} else |err| {
            if (err == error.Canceled and caller == target) delivered_by = name;
        };
        return result;
    }

    fn cancelTarget() void {
        // It may have finished meanwhile.
        const fiber = target orelse return;
        requested = true;
        backend.runtime.current().requestCancel(fiber);
    }
};

/// A bit of everything.
fn program(io: Io, gpa: std.mem.Allocator, dir: Io.Dir) !void {
    // Files
    try dir.createDirPath(io, "a/b");
    try dir.writeFile(io, .{ .sub_path = "a/b/f", .data = "contents" });
    const text = try dir.readFileAlloc(io, "a/b/f", gpa, .unlimited);
    defer gpa.free(text);
    if (!std.mem.eql(u8, text, "contents")) return error.WrongContents;
    try dir.deleteTree(io, "a");

    // A server and clients
    const any: net.IpAddress = .{ .ip4 = .loopback(0) };
    var server = try any.listen(io, .{});
    defer server.deinit(io);
    var serving = try io.concurrent(serve, .{ io, &server });
    defer if (serving.cancel(io)) |_| {} else |_| {};
    for (0..2) |_| {
        const stream = try server.socket.address.connect(io, .{ .mode = .stream });
        defer stream.close(io);
        var in: [8]u8 = undefined;
        var out: [8]u8 = undefined;
        var reader = stream.reader(io, &in);
        var writer = stream.writer(io, &out);
        writer.interface.writeAll("ping") catch return writer.err.?;
        writer.interface.flush() catch return writer.err.?;
        var reply: [4]u8 = undefined;
        reader.interface.readSliceAll(&reply) catch |err| switch (err) {
            error.ReadFailed => return reader.err.?,
            error.EndOfStream => |e| return e,
        };
        if (!std.mem.eql(u8, &reply, "ping")) return error.WrongReply;
    }

    // Synchronization
    var mutex: Io.Mutex = .init;
    var n: u32 = 0;
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..3) |_| group.async(io, increment, .{ io, &mutex, &n });
    try group.await(io);
    if (n != 3) return error.WrongCount;

    // Timeouts
    var buffer: [8]u8 = undefined;
    const socket = try any.bind(io, .{ .mode = .dgram });
    defer socket.close(io);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromMicroseconds(100), .clock = .awake } };
    if (socket.receiveTimeout(io, &buffer, timeout)) |_| return error.WrongMessage else |err| switch (err) {
        error.Timeout => {},
        else => |e| return e,
    }

    // Processes
    const result = try std.process.run(gpa, io, .{ .argv = &.{ "echo", "hello" } });
    defer gpa.free(result.stdout);
    defer gpa.free(result.stderr);
    if (!std.mem.eql(u8, result.stdout, "hello\n")) return error.WrongOutput;
}

fn serve(io: Io, server: *net.Server) !void {
    while (true) {
        const stream = try server.accept(io);
        defer stream.close(io);
        var in: [8]u8 = undefined;
        var out: [8]u8 = undefined;
        var reader = stream.reader(io, &in);
        var writer = stream.writer(io, &out);
        _ = reader.interface.streamExact(&writer.interface, 4) catch return;
        writer.interface.flush() catch return;
    }
}

fn increment(io: Io, mutex: *Io.Mutex, n: *u32) void {
    mutex.lockUncancelable(io);
    defer mutex.unlock(io);
    const old = n.*;
    const protection = io.swapCancelProtection(.blocked);
    defer _ = io.swapCancelProtection(protection);
    io.sleep(.fromMicroseconds(10), .awake) catch unreachable;
    n.* = old + 1;
}

const Run = struct {
    gpa: std.mem.Allocator,
    dir: Io.Dir,
    result: anyerror!void = undefined,
    /// The request had not been delivered when the program ended.
    late: bool = undefined,

    fn run(r: *Run) void {
        Injector.target = backend.runtime.current().current;
        r.result = program(Injector.io, r.gpa, r.dir);
        Injector.target = null;
        r.late = if (backend.io.checkCancel()) |_| false else |_| true;
    }

    fn start(r: *Run) !void {
        Injector.calls = 0;
        Injector.requested = false;
        Injector.delivered_by = "";
        var future = try backend.io.concurrent(run, .{r});
        future.await(backend.io);
        for (0..backend.workers) |i|
            try testing.expectEqual(0, backend.runtime.schedulerAt(i).ring.in_flight);
        try testing.expectEqual(0, backend.runtime.live.load(.monotonic));
    }
};

fn sweep(moment: Injector.Moment) !void {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var r: Run = .{ .gpa = testing.allocator, .dir = tmp.dir };
    Injector.cancel_at = 0;
    try r.start();
    try r.result;
    // Children are not always as quick, so the number of calls varies a bit.
    const total = Injector.calls;
    Injector.moment = moment;
    var canceled: u32 = 0;
    var missed: u32 = 0;
    for (1..total + 1) |i| {
        Injector.cancel_at = @intCast(i);
        try r.start();
        errdefer std.debug.print("canceled at call {d} of {d}\n", .{ i, total });
        if (r.result) |_| {
            // Either the request came too late and is still there, or std has
            // swallowed it: `File.Reader` ignores all errors of `getSize`.
            if (!Injector.requested) missed += 1;
            if (Injector.requested and !r.late)
                try testing.expectEqualStrings("fileStat", Injector.delivered_by);
        } else |err| {
            try testing.expectEqual(error.Canceled, err);
            try testing.expect(!r.late);
            canceled += 1;
        }
        tmp.dir.deleteTree(backend.io, "a") catch {};
    }
    // Most calls are cancelation points, or are followed by one.
    try testing.expect(total > 50);
    try testing.expect(canceled > total / 2);
    // The program ended before the call, or while it was under way.
    try testing.expect(missed <= total / 10);
}

test "canceling before every call" {
    try sweep(.before_the_call);
}

test "canceling during every call" {
    try sweep(.during_the_call);
}

test "failing allocations" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    Injector.cancel_at = 0;
    const saved = backend.runtime.gpa;
    defer backend.runtime.gpa = saved;
    var fail_index: usize = 0;
    while (true) : (fail_index += 1) {
        // Used by the program and the runtime, but not by `Io.Threaded`.
        var failing: testing.FailingAllocator = .init(testing.allocator, .{ .fail_index = fail_index });
        backend.runtime.gpa = failing.allocator();
        var r: Run = .{ .gpa = failing.allocator(), .dir = tmp.dir };
        try r.start();
        backend.runtime.gpa = saved;
        try testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
        if (!failing.has_induced_failure) {
            try r.result;
            break;
        }
        if (r.result) |_| {} else |err| switch (err) {
            error.OutOfMemory, error.ConcurrencyUnavailable => {},
            else => |e| return e,
        }
        tmp.dir.deleteTree(backend.io, "a") catch {};
    }
    try testing.expect(fail_index > 3);
}
