//! Failures of the operating system.
const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;
const testing = std.testing;
const expect = testing.expect;
const expectEqual = testing.expectEqual;
const expectError = testing.expectError;
const zio = @import("zio");
const backend = @import("backend");
const io = backend.io;
const util = @import("util.zig");

fn initElsewhere() zio.Runtime.InitError!void {
    const S = struct {
        fn run(result: *zio.Runtime.InitError!void) void {
            var rt: zio.Runtime = undefined;
            result.* = rt.init(testing.allocator, .{});
            if (result.*) |_| rt.deinit() else |_| {}
        }
    };
    var result: zio.Runtime.InitError!void = undefined;
    const thread = std.Thread.spawn(.{}, S.run, .{&result}) catch unreachable;
    thread.join();
    return result;
}

fn setLimit(resource: linux.rlimit_resource, limit: u64) !linux.rlimit {
    var old: linux.rlimit = undefined;
    if (linux.errno(linux.getrlimit(resource, &old)) != .SUCCESS) return error.Limit;
    const new: linux.rlimit = .{ .cur = limit, .max = old.max };
    if (linux.errno(linux.setrlimit(resource, &new)) != .SUCCESS) return error.Limit;
    return old;
}

test "no descriptors left" {
    const pair: util.Pair = try .pipe();
    defer pair.close();
    var server = try (Io.net.IpAddress{ .ip4 = .loopback(0) }).listen(io, .{});
    defer server.deinit(io);
    const client = try server.socket.address.connect(io, .{ .mode = .stream });
    defer client.close(io);

    const old = try setLimit(.NOFILE, @intCast(pair.fds[0]));
    defer _ = linux.setrlimit(.NOFILE, &old);
    try expectError(error.ProcessFdQuotaExceeded, initElsewhere());
    try expectError(error.ProcessFdQuotaExceeded, server.accept(io));
    try expectError(error.ProcessFdQuotaExceeded, server.socket.address.connect(io, .{ .mode = .stream }));
    _ = linux.setrlimit(.NOFILE, &old);
    try initElsewhere();
    const stream = try server.accept(io);
    stream.close(io);
}

test "no address space left" {
    const S = struct {
        fn nothing() void {}
    };
    const old = try setLimit(.AS, 1 << 20);
    defer _ = linux.setrlimit(.AS, &old);
    try expectError(error.ConcurrencyUnavailable, io.concurrent(S.nothing, .{}));
    var future = io.async(S.nothing, .{});
    future.await(io);
}

test "no threads left" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    backend.runtime.threaded.concurrent_limit = .nothing;
    // Blocking the loop instead could be a deadlock.
    try expectError(error.SystemResources, tmp.dir.writeFile(io, .{ .sub_path = "f", .data = "x" }));
    var buffer: [4]Io.net.HostName.LookupResult = undefined;
    var results: Io.Queue(Io.net.HostName.LookupResult) = .init(&buffer);
    try expectError(error.SystemResources, (try Io.net.HostName.init("localhost")).lookup(io, &results, .{ .port = 80 }));
    try expectError(error.Closed, results.getOne(io));
    backend.runtime.threaded.concurrent_limit = .unlimited;
    try tmp.dir.writeFile(io, .{ .sub_path = "f", .data = "x" });
}

test "no thread left to cancel a call with" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    if (linux.errno(linux.mknodat(tmp.dir.handle, "fifo", linux.S.IFIFO | 0o600, 0)) != .SUCCESS)
        return error.Mkfifo;
    backend.runtime.threaded.concurrent_limit = .limited(1);
    const S = struct {
        fn f(dir: Io.Dir) !void {
            const file = try dir.openFile(io, "fifo", .{});
            file.close(io);
        }
    };
    var future = try io.concurrent(S.f, .{tmp.dir});
    try util.sleepMs(io, 5);
    try expectError(error.Canceled, future.cancel(io));
}

test "changing owners" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "f", .data = "x" });
    const uid = linux.getuid();
    const gid = linux.getgid();
    try tmp.dir.setFileOwner(io, "f", uid, gid, .{});
    try tmp.dir.setFileOwner(io, "f", null, null, .{ .follow_symlinks = false });
    try expectError(error.FileNotFound, tmp.dir.setFileOwner(io, "g", uid, gid, .{}));
    if (uid != 0) try expectError(error.PermissionDenied, tmp.dir.setFileOwner(io, "f", 0, null, .{}));
}

test "a storm of signals" {
    const S = struct {
        var count: std.atomic.Value(u32) = .init(0);
        fn handler(_: linux.SIG) callconv(.c) void {
            _ = count.fetchAdd(1, .monotonic);
        }
        fn send(stop: *std.atomic.Value(bool), pid: i32, tid: i32) void {
            while (!stop.load(.monotonic)) {
                _ = linux.tgkill(pid, tid, .USR1);
                for (0..2000) |_| std.atomic.spinLoopHint();
            }
        }
        fn sleeper(n: *u32) !void {
            const start = Io.Timestamp.now(io, .awake);
            try util.sleepMs(io, 10);
            try expect(util.elapsedMs(io, start) >= 10);
            util.increment(n);
        }
        fn sleeperOrFail(n: *u32) void {
            sleeper(n) catch {};
        }
    };
    // Without SA_RESTART, so that waiting in the ring is interrupted.
    const action: linux.Sigaction = .{ .handler = .{ .handler = S.handler }, .mask = linux.sigemptyset(), .flags = 0 };
    if (linux.errno(linux.sigaction(.USR1, &action, null)) != .SUCCESS) return error.Sigaction;
    var stop: std.atomic.Value(bool) = .init(false);
    const thread = try std.Thread.spawn(.{}, S.send, .{ &stop, linux.getpid(), linux.gettid() });
    defer {
        stop.store(true, .monotonic);
        thread.join();
    }
    const pipe: util.Pair = try .pipe();
    defer pipe.close();
    for (0..20) |_| {
        var n: u32 = 0;
        var group: Io.Group = .init;
        for (0..20) |_| try group.concurrent(io, S.sleeperOrFail, .{&n});
        try group.await(io);
        try expectEqual(20, n);
        pipe.write("x");
        var buffer: [2]u8 = undefined;
        try expectEqual(1, try pipe.file(0).readStreaming(io, &.{&buffer}));
    }
    try expect(S.count.load(.monotonic) > 100);
}

/// Makes a system call fail in this process.
fn forbid(syscall: linux.SYS, errno: linux.E) !void {
    const Instruction = extern struct { code: u16, jt: u8 = 0, jf: u8 = 0, k: u32 };
    const filter = [_]Instruction{
        .{ .code = 0x20, .k = 0 }, // load the number
        .{ .code = 0x15, .jf = 1, .k = @intCast(@backingInt(syscall)) }, // skip one if different
        .{ .code = 0x06, .k = 0x00050000 | @as(u32, @backingInt(errno)) }, // SECCOMP_RET_ERRNO
        .{ .code = 0x06, .k = 0x7fff0000 }, // SECCOMP_RET_ALLOW
    };
    const Program = extern struct { len: u16, filter: [*]const Instruction };
    const program: Program = .{ .len = filter.len, .filter = &filter };
    if (linux.errno(linux.prctl(@backingInt(linux.PR.SET_NO_NEW_PRIVS), 1, 0, 0, 0)) != .SUCCESS)
        return error.Prctl;
    if (linux.errno(linux.seccomp(1, 0, &program)) != .SUCCESS) return error.Seccomp;
}

test "io_uring is forbidden" {
    try initElsewhere();
    try forbid(.io_uring_setup, .PERM);
    try expectError(error.PermissionDenied, initElsewhere());
}

test "io_uring does not exist" {
    try forbid(.io_uring_setup, .NOSYS);
    try expectError(error.IoUringUnsupported, initElsewhere());
}

test "io_uring lacks something" {
    // Fails after the ring was set up. The runner checks that it is closed.
    try forbid(.io_uring_register, .INVAL);
    try expectError(error.IoUringUnsupported, initElsewhere());
}
