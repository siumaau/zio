const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;
const zio = @import("zio");

pub fn ms(n: i64) Io.Timeout {
    return .{ .duration = .{ .raw = .fromMilliseconds(n), .clock = .awake } };
}

pub fn sleepMs(io: Io, n: i64) Io.Cancelable!void {
    return io.sleep(.fromMilliseconds(n), .awake);
}

/// Until all tasks that can run have come to wait. With several workers, others
/// than this one have to get there.
pub fn settle(io: Io) Io.Cancelable!void {
    return sleepMs(io, if (@import("backend").workers == 1) 5 else 50);
}

/// Lets the other tasks and the ring run.
pub fn yield(io: Io) void {
    io.sleep(.zero, .awake) catch unreachable;
}

pub fn elapsedMs(io: Io, since: Io.Timestamp) i64 {
    return since.untilNow(io, .awake).toMilliseconds();
}

/// Runs `function` with a runtime of its own on another thread.
pub fn withRuntime(options: zio.Runtime.Options, function: *const fn (*zio.Runtime) anyerror!void) !void {
    const S = struct {
        fn run(o: zio.Runtime.Options, f: *const fn (*zio.Runtime) anyerror!void, result: *anyerror!void) void {
            result.* = body(o, f);
        }
        fn body(o: zio.Runtime.Options, f: *const fn (*zio.Runtime) anyerror!void) !void {
            var rt: zio.Runtime = undefined;
            try rt.init(std.testing.allocator, o);
            defer rt.deinit();
            try f(&rt);
        }
    };
    var result: anyerror!void = undefined;
    const thread = try std.Thread.spawn(.{}, S.run, .{ options, function, &result });
    thread.join();
    return result;
}

pub const Pair = struct {
    fds: [2]linux.fd_t,

    pub fn socket(mode: u32) !Pair {
        var p: Pair = undefined;
        if (linux.errno(linux.socketpair(linux.AF.UNIX, mode | linux.SOCK.CLOEXEC, 0, &p.fds)) != .SUCCESS)
            return error.SocketPair;
        return p;
    }

    /// The first descriptor is the end to read from.
    pub fn pipe() !Pair {
        var p: Pair = undefined;
        if (linux.errno(linux.pipe2(&p.fds, .{ .CLOEXEC = true })) != .SUCCESS) return error.Pipe;
        return p;
    }

    pub fn close(p: Pair) void {
        for (p.fds) |fd| _ = linux.close(fd);
    }

    pub fn file(p: Pair, index: u1) Io.File {
        return .{ .handle = p.fds[index], .flags = .{ .nonblocking = false } };
    }

    pub fn write(p: Pair, bytes: []const u8) void {
        std.debug.assert(linux.write(p.fds[1], bytes.ptr, bytes.len) == bytes.len);
    }
};

/// Tasks may run at the same time, depending on the options of the build.
pub fn increment(counter: *u32) void {
    _ = @atomicRmw(u32, counter, .Add, 1, .monotonic);
}
