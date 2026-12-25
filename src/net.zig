//! Accepting, connecting and looking up names.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const linux = std.os.linux;
const Threaded = Io.Threaded;
const unexpectedErrno = std.posix.unexpectedErrno;
const errnoBug = Threaded.errnoBug;

const Ring = @import("Ring.zig");
const Runtime = @import("Runtime.zig");
const offload = @import("offload.zig");
const operations = @import("operations.zig");
const time = @import("time.zig");

pub fn accept(
    userdata: ?*anyopaque,
    listener: net.Socket.Handle,
    options: net.Server.AcceptOptions,
) net.Server.AcceptError!net.Socket {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner())
        return rt.blocking.vtable.netAccept(rt.blocking.userdata, listener, options);
    const s = &rt.scheduler;
    while (true) {
        try s.checkCancel();
        var address: Threaded.PosixAddress = undefined;
        address.any.family = linux.AF.UNSPEC;
        var address_len: linux.socklen_t = @sizeOf(Threaded.PosixAddress);
        var sqe: linux.io_uring_sqe = undefined;
        sqe.prep_accept(listener, &address.any, &address_len, linux.SOCK.CLOEXEC);
        const raw = s.perform(&sqe, null, .cancelable);
        return switch (Ring.errnoOf(raw)) {
            .SUCCESS => .{ .handle = raw, .address = Threaded.addressFromPosix(&address) },
            .INTR, .CANCELED => continue,
            .CONNABORTED => error.ConnectionAborted,
            .INVAL => error.SocketNotListening,
            .MFILE => error.ProcessFdQuotaExceeded,
            .NFILE => error.SystemFdQuotaExceeded,
            .NOBUFS, .NOMEM => error.SystemResources,
            .PROTO => error.ProtocolFailure,
            .PERM => error.BlockedByFirewall,
            .AGAIN, .BADF, .FAULT, .NOTSOCK, .OPNOTSUPP => |e| errnoBug(e),
            else => |e| unexpectedErrno(e),
        };
    }
}

const SocketError = error{
    AddressFamilyUnsupported,
    ProtocolUnsupportedBySystem,
    ProcessFdQuotaExceeded,
    SystemFdQuotaExceeded,
    SystemResources,
    ProtocolUnsupportedByAddressFamily,
    SocketModeUnsupported,
    Unexpected,
};

fn openSocket(family: linux.sa_family_t, mode: u32, protocol: u32) SocketError!net.Socket.Handle {
    const rc = linux.socket(family, mode | linux.SOCK.CLOEXEC, protocol);
    return switch (linux.errno(rc)) {
        .SUCCESS => @intCast(rc),
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        .INVAL => error.ProtocolUnsupportedBySystem,
        .MFILE => error.ProcessFdQuotaExceeded,
        .NFILE => error.SystemFdQuotaExceeded,
        .NOBUFS, .NOMEM => error.SystemResources,
        .PROTONOSUPPORT => error.ProtocolUnsupportedByAddressFamily,
        .PROTOTYPE => error.SocketModeUnsupported,
        else => |e| unexpectedErrno(e),
    };
}

/// Returns the raw result of connecting, or `error.Timeout` once `deadline`
/// passes.
fn connectSocket(
    rt: *Runtime,
    socket: net.Socket.Handle,
    address: *const linux.sockaddr,
    address_len: linux.socklen_t,
    deadline: ?*const Ring.Deadline,
) (Io.Cancelable || Io.Timeout.Error)!linux.E {
    const s = &rt.scheduler;
    while (true) {
        try s.checkCancel();
        var sqe: linux.io_uring_sqe = undefined;
        sqe.prep_connect(socket, address, address_len);
        const raw = s.perform(&sqe, deadline, .cancelable);
        if (!operations.isInterruption(raw)) return Ring.errnoOf(raw);
        try s.checkCancel();
        // Nobody asked for a stop, so it was the deadline.
        if (deadline != null) return error.Timeout;
    }
}

/// For other threads. Waits in short steps to notice a cancel request. On
/// failure the caller closes the socket, in whatever mode it is.
fn connectBlocking(
    io: Io,
    socket: net.Socket.Handle,
    address: *const linux.sockaddr,
    address_len: linux.socklen_t,
    timeout: Io.Timeout,
) (Io.Cancelable || Io.Timeout.Error)!linux.E {
    const deadline = timeout.toTimestamp(io).?;
    const flags = linux.fcntl(socket, linux.F.GETFL, 0);
    if (linux.errno(flags) != .SUCCESS) return linux.errno(flags);
    const nonblock: u32 = @bitCast(linux.O{ .NONBLOCK = true });
    const set = linux.errno(linux.fcntl(socket, linux.F.SETFL, flags | nonblock));
    if (set != .SUCCESS) return set;
    const errno = linux.errno(linux.connect(socket, address, address_len));
    switch (errno) {
        .SUCCESS => return linux.errno(linux.fcntl(socket, linux.F.SETFL, flags)),
        .INPROGRESS, .INTR => {},
        else => return errno,
    }
    var poll: [1]linux.pollfd = .{.{ .fd = socket, .events = linux.POLL.OUT, .revents = 0 }};
    while (poll[0].revents == 0) {
        try io.checkCancel();
        const left = deadline.raw.nanoseconds - Io.Timestamp.now(io, deadline.clock).nanoseconds;
        if (left <= 0) return error.Timeout;
        const step = @min(@divFloor(left, std.time.ns_per_ms) + 1, 10);
        switch (linux.errno(linux.poll(&poll, poll.len, @intCast(step)))) {
            .SUCCESS, .INTR => {},
            else => |e| return e,
        }
    }
    var result: i32 = 0;
    var result_len: linux.socklen_t = @sizeOf(i32);
    const got = linux.errno(linux.getsockopt(
        socket,
        linux.SOL.SOCKET,
        linux.SO.ERROR,
        @ptrCast(&result),
        &result_len,
    ));
    if (got != .SUCCESS) return got;
    if (result != 0) return @fromBackingInt(@intCast(result));
    return linux.errno(linux.fcntl(socket, linux.F.SETFL, flags));
}

pub fn connectIp(
    userdata: ?*anyopaque,
    address: *const net.IpAddress,
    options: net.IpAddress.ConnectOptions,
) net.IpAddress.ConnectError!net.Socket {
    const rt: *Runtime = .from(userdata);
    // `Io.Threaded` does not implement the timeout.
    if (!rt.isOwner() and options.timeout == .none)
        return rt.blocking.vtable.netConnectIp(rt.blocking.userdata, address, options);
    try rt.io().checkCancel();
    const family = Threaded.posixAddressFamily(address);
    const mode, const protocol =
        try Threaded.posixSocketModeProtocol(family, options.mode, options.protocol);
    const socket = try openSocket(family, mode, protocol);
    errdefer _ = linux.close(socket);

    var storage: Threaded.PosixAddress = undefined;
    var storage_len = Threaded.addressToPosix(address, &storage);
    const errno = if (rt.isOwner()) errno: {
        const deadline = time.deadlineFrom(rt, options.timeout);
        break :errno try connectSocket(
            rt,
            socket,
            &storage.any,
            storage_len,
            if (deadline) |*d| d else null,
        );
    } else try connectBlocking(rt.blocking, socket, &storage.any, storage_len, options.timeout);
    switch (errno) {
        .SUCCESS => {},
        .ADDRNOTAVAIL => return error.AddressUnavailable,
        .AFNOSUPPORT => return error.AddressFamilyUnsupported,
        .AGAIN, .INPROGRESS => return error.WouldBlock,
        .ALREADY => return error.ConnectionPending,
        .CONNREFUSED => return error.ConnectionRefused,
        .CONNRESET => return error.ConnectionResetByPeer,
        .HOSTUNREACH => return error.HostUnreachable,
        .NETUNREACH => return error.NetworkUnreachable,
        .TIMEDOUT => return error.Timeout,
        .ACCES, .PERM => return error.AccessDenied,
        .NETDOWN => return error.NetworkDown,
        .NOBUFS, .NOMEM => return error.SystemResources,
        .BADF, .CONNABORTED, .FAULT, .ISCONN, .NOENT, .NOTSOCK, .PROTOTYPE => |e| return errnoBug(e),
        else => |e| return unexpectedErrno(e),
    }
    storage_len = @sizeOf(Threaded.PosixAddress);
    switch (linux.errno(linux.getsockname(socket, &storage.any, &storage_len))) {
        .SUCCESS => {},
        .NOBUFS => return error.SystemResources,
        else => |e| return unexpectedErrno(e),
    }
    return .{ .handle = socket, .address = Threaded.addressFromPosix(&storage) };
}

pub fn connectUnix(
    userdata: ?*anyopaque,
    address: *const net.UnixAddress,
) net.UnixAddress.ConnectError!net.Socket.Handle {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.netConnectUnix(rt.blocking.userdata, address);
    try rt.scheduler.checkCancel();
    const socket = openSocket(linux.AF.UNIX, linux.SOCK.STREAM, 0) catch |err| return switch (err) {
        error.ProtocolUnsupportedByAddressFamily => error.AddressFamilyUnsupported,
        else => |e| e,
    };
    errdefer _ = linux.close(socket);

    var storage: linux.sockaddr.un = .{ .path = @splat(0) };
    @memcpy(storage.path[0..address.path.len], address.path);
    // The terminator is optional when the path fills the buffer.
    const path_len = @min(address.path.len + 1, storage.path.len);
    const storage_len: linux.socklen_t = @intCast(@offsetOf(linux.sockaddr.un, "path") + path_len);
    const errno = connectSocket(rt, socket, @ptrCast(&storage), storage_len, null) catch |err| switch (err) {
        error.Timeout => unreachable, // no deadline
        error.Canceled => |e| return e,
    };
    return switch (errno) {
        .SUCCESS => socket,
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        .AGAIN, .INPROGRESS => error.WouldBlock,
        .ACCES => error.AccessDenied,
        .LOOP => error.SymLinkLoop,
        .NOENT => error.FileNotFound,
        .NOTDIR => error.NotDir,
        .ROFS => error.ReadOnlyFileSystem,
        .PERM => error.PermissionDenied,
        .CONNREFUSED => error.ConnectionRefused,
        .NOBUFS, .NOMEM => error.SystemResources,
        .BADF, .CONNABORTED, .FAULT, .ISCONN, .NOTSOCK, .PROTOTYPE => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

/// `Io.Threaded` does not implement this one.
pub fn interfaceName(
    userdata: ?*anyopaque,
    interface: net.Interface,
) net.Interface.NameError!net.Interface.Name {
    const rt: *Runtime = .from(userdata);
    try rt.io().checkCancel();
    const socket = openSocket(linux.AF.UNIX, linux.SOCK.DGRAM, 0) catch return error.Unexpected;
    defer _ = linux.close(socket);
    var request: linux.ifreq = undefined;
    request.ifru.ivalue = @bitCast(interface.index);
    return switch (linux.errno(linux.ioctl(socket, linux.SIOCGIFNAME, @intFromPtr(&request)))) {
        .SUCCESS => .fromSlice(std.mem.sliceTo(&request.ifrn.name, 0)),
        .NODEV => error.InterfaceNotFound,
        else => |e| unexpectedErrno(e),
    };
}

/// `resolved` has to be closed in any case. `Io.Threaded` does that, but only
/// if it is called.
pub fn lookup(
    userdata: ?*anyopaque,
    host_name: net.HostName,
    resolved: *Io.Queue(net.HostName.LookupResult),
    options: net.HostName.LookupOptions,
) net.HostName.LookupError!void {
    const rt: *Runtime = .from(userdata);
    const args = .{ rt, host_name, resolved, options };
    if (!rt.isOwner()) return @call(.auto, lookupBlocking, args);
    rt.scheduler.checkCancel() catch |err| {
        resolved.close(rt.io());
        return err;
    };
    return offload.tryRun(rt, net.HostName.LookupError!void, &lookupBlocking, args) catch {
        resolved.close(rt.io());
        return error.SystemResources;
    };
}

/// `Io.Threaded` would wake those who wait for `resolved` through its own
/// futexes, where no task of the runtime is found. So it gets another queue.
fn lookupBlocking(
    rt: *Runtime,
    host_name: net.HostName,
    resolved: *Io.Queue(net.HostName.LookupResult),
    options: net.HostName.LookupOptions,
) net.HostName.LookupError!void {
    const blocking = rt.blocking;
    defer resolved.close(rt.io());
    var buffer: [16]net.HostName.LookupResult = undefined;
    var results: Io.Queue(net.HostName.LookupResult) = .init(&buffer);
    var future = blocking.concurrent(
        lookupThreaded,
        .{ blocking, host_name, &results, options },
    ) catch return error.SystemResources;
    errdefer future.cancel(blocking) catch {};
    while (results.getOne(blocking)) |result| {
        resolved.putOne(rt.io(), result) catch |err| switch (err) {
            error.Closed => unreachable, // not before this function returns
            error.Canceled => |e| return e,
        };
    } else |err| switch (err) {
        error.Closed => {},
        error.Canceled => |e| return e,
    }
    return future.await(blocking);
}

fn lookupThreaded(
    blocking: Io,
    host_name: net.HostName,
    results: *Io.Queue(net.HostName.LookupResult),
    options: net.HostName.LookupOptions,
) net.HostName.LookupError!void {
    return blocking.vtable.netLookup(blocking.userdata, host_name, results, options);
}
