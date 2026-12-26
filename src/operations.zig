//! `Io.Operation` as resumable requests to the ring, shared by `operate` and
//! batches, and the positional file calls that work the same way.
const std = @import("std");
const Io = std.Io;
const File = Io.File;
const net = Io.net;
const assert = std.debug.assert;
const linux = std.os.linux;
const Threaded = Io.Threaded;
const unexpectedErrno = std.posix.unexpectedErrno;
const errnoBug = Threaded.errnoBug;

const Ring = @import("Ring.zig");
const Runtime = @import("Runtime.zig");
const offload = @import("offload.zig");

const max_iovecs = 16;
const splat_buffer_size = 64;
/// The file position of the descriptor instead of an explicit offset.
const current_position = std.math.maxInt(u64);

/// Buffers of a vectored write in the shape std describes them.
pub const WriteVector = struct {
    iovecs: [max_iovecs]std.posix.iovec_const,
    len: usize,
    splat_buffer: [splat_buffer_size]u8,

    /// `v` must not move afterwards.
    pub fn fill(v: *WriteVector, header: []const u8, data: []const []const u8, splat: usize) void {
        v.len = 0;
        v.add(header);
        if (data.len == 0) return;
        for (data[0 .. data.len - 1]) |bytes| v.add(bytes);
        const pattern = data[data.len - 1];
        if (pattern.len == 1 and splat > 1) {
            @memset(&v.splat_buffer, pattern[0]);
            var remaining = splat;
            while (remaining != 0 and v.len < max_iovecs) {
                const n = @min(remaining, splat_buffer_size);
                v.add(v.splat_buffer[0..n]);
                remaining -= n;
            }
        } else if (pattern.len != 0) {
            for (0..@min(splat, max_iovecs - v.len)) |_| v.add(pattern);
        }
    }

    fn add(v: *WriteVector, bytes: []const u8) void {
        // The kernel checks addresses of empty buffers too.
        if (bytes.len == 0 or v.len == max_iovecs) return;
        v.iovecs[v.len] = .{ .base = bytes.ptr, .len = bytes.len };
        v.len += 1;
    }

    pub fn slice(v: *const WriteVector) []const std.posix.iovec_const {
        return v.iovecs[0..v.len];
    }
};

pub const ReadVector = struct {
    iovecs: [max_iovecs]std.posix.iovec,
    len: usize,

    pub fn fill(v: *ReadVector, data: []const []u8) void {
        v.len = 0;
        for (data) |bytes| {
            if (v.len == max_iovecs) break;
            if (bytes.len == 0) continue;
            v.iovecs[v.len] = .{ .base = bytes.ptr, .len = bytes.len };
            v.len += 1;
        }
    }

    pub fn slice(v: *const ReadVector) []const std.posix.iovec {
        return v.iovecs[0..v.len];
    }
};

/// One `Io.Operation` on its way through the ring. The kernel refers to it, so
/// it must not move while a request is in flight.
pub const Request = struct {
    operation: Io.Operation,
    /// Messages sent so far by `net_send`.
    sent: usize,
    message: linux.msghdr,
    address: Threaded.PosixAddress,
    read: ReadVector,
    write: WriteVector,
    /// Where a streaming operation on a file started. Null without positions.
    position: ?u64,

    pub const Step = union(enum) {
        /// Submit the entry that was prepared.
        submit,
        result: Io.Operation.Result,
    };

    pub fn init(r: *Request, operation: Io.Operation) void {
        r.operation = operation;
        r.sent = 0;
    }

    /// Prepares the next request to the kernel, or finishes without one.
    pub fn prepare(r: *Request, sqe: *linux.io_uring_sqe) Step {
        switch (r.operation) {
            .file_read_streaming => |*o| {
                r.read.fill(o.data);
                if (r.read.len == 0) return .{ .result = .{ .file_read_streaming = 0 } };
                r.position = positionOf(o.file);
                sqe.prep_readv(o.file.handle, r.read.slice(), current_position);
            },
            .file_write_streaming => |*o| {
                r.write.fill(o.header, o.data, o.splat);
                if (r.write.len == 0) return .{ .result = .{ .file_write_streaming = 0 } };
                r.position = positionOf(o.file);
                sqe.prep_writev(o.file.handle, r.write.slice(), current_position);
            },
            .device_io_control => unreachable, // has no ring operation
            .net_read => |*o| {
                r.read.fill(o.data);
                r.message = .{
                    .name = null,
                    .namelen = 0,
                    .iov = &r.read.iovecs,
                    .iovlen = @intCast(r.read.len),
                    .control = if (o.control.len == 0) null else o.control.ptr,
                    .controllen = @intCast(o.control.len),
                    .flags = 0,
                };
                sqe.prep_recvmsg(o.socket_handle, &r.message, linux.MSG.CMSG_CLOEXEC);
            },
            .net_write => |*o| {
                r.write.fill(o.header, o.data, o.splat);
                r.message = .{
                    .name = null,
                    .namelen = 0,
                    .iov = @ptrCast(&r.write.iovecs),
                    .iovlen = @intCast(r.write.len),
                    .control = if (o.control.len == 0) null else @constCast(o.control.ptr),
                    .controllen = @intCast(o.control.len),
                    .flags = 0,
                };
                sqe.prep_sendmsg(o.socket_handle, @ptrCast(&r.message), linux.MSG.NOSIGNAL);
            },
            .net_receive => |*o| {
                if (o.message_buffer.len == 0) return .{ .result = .{ .net_receive = .{ null, 0 } } };
                r.prepareReceive(&o.message_buffer[0], o.data_buffer);
                sqe.prep_recvmsg(o.socket_handle, &r.message, receiveFlags(o.flags));
            },
            .net_send => |*o| {
                if (r.sent == o.messages.len)
                    return .{ .result = .{ .net_send = .{ null, r.sent } } };
                const m = &o.messages[r.sent];
                r.write.len = 1;
                r.write.iovecs[0] = .{ .base = m.data_ptr, .len = m.data_len };
                r.message = .{
                    .name = &r.address.any,
                    .namelen = Threaded.addressToPosix(m.address, &r.address),
                    .iov = @ptrCast(&r.write.iovecs),
                    .iovlen = 1,
                    .control = if (m.control.len == 0) null else @constCast(m.control.ptr),
                    .controllen = @intCast(m.control.len),
                    .flags = 0,
                };
                sqe.prep_sendmsg(o.socket_handle, @ptrCast(&r.message), sendFlags(o.flags));
            },
        }
        return .submit;
    }

    /// Takes the result of the prepared request, which must not be an
    /// interruption. Null means there is more to do: `prepare` again.
    pub fn complete(r: *Request, raw: i32) ?Io.Operation.Result {
        const errno = Ring.errnoOf(raw);
        const n: usize = @max(raw, 0);
        return switch (r.operation) {
            .file_read_streaming => |*o| .{ .file_read_streaming = switch (errno) {
                .SUCCESS => if (n == 0) error.EndOfStream else n: {
                    r.movePosition(o.file, n, r.read.slice());
                    break :n n;
                },
                else => readStreamingError(errno),
            } },
            .file_write_streaming => |*o| .{ .file_write_streaming = switch (errno) {
                .SUCCESS => n: {
                    r.movePosition(o.file, n, r.write.iovecs[0..r.write.len]);
                    break :n n;
                },
                else => writeStreamingError(errno),
            } },
            .device_io_control => unreachable,
            .net_read => .{ .net_read = switch (errno) {
                .SUCCESS => .{
                    .data_len = n,
                    .control_len = r.message.controllen,
                    .control_truncated = r.message.flags & linux.MSG.CTRUNC != 0,
                },
                else => netReadError(errno),
            } },
            .net_write => .{ .net_write = switch (errno) {
                .SUCCESS => n,
                else => netWriteError(errno),
            } },
            .net_receive => |*o| .{ .net_receive = switch (errno) {
                .SUCCESS => received: {
                    r.finishReceive(&o.message_buffer[0], o.data_buffer, n);
                    break :received r.receiveQueued(o);
                },
                else => .{ receiveError(errno), 0 },
            } },
            .net_send => |*o| {
                if (errno != .SUCCESS) return .{ .net_send = .{ sendError(errno), r.sent } };
                o.messages[r.sent].data_len = n;
                r.sent += 1;
                if (r.sent < o.messages.len) return null;
                return .{ .net_send = .{ null, r.sent } };
            },
        };
    }

    /// If the kernel transfers a part and then fails, because the disk is full
    /// for example, the ring reports the part but leaves the position where it
    /// was. The next transfer would go to the same place, and overwrite what was
    /// written. System calls do move it in that case.
    fn movePosition(r: *const Request, file: File, n: usize, vectors: anytype) void {
        const before = r.position orelse return;
        var requested: usize = 0;
        for (vectors) |vector| requested += vector.len;
        if (n == requested or n == 0) return;
        if (positionOf(file) != before) return;
        const flags = linux.fcntl(file.handle, linux.F.GETFL, 0);
        const append = linux.errno(flags) == .SUCCESS and
            @as(linux.O, @bitCast(@as(u32, @truncate(flags)))).APPEND and
            r.operation == .file_write_streaming;
        _ = if (append)
            linux.lseek(file.handle, 0, linux.SEEK.END)
        else
            linux.lseek(file.handle, @intCast(before + n), linux.SEEK.SET);
    }

    /// The result to report if the operation stops here because of a cancel
    /// request or a timeout. Null if nothing has happened yet.
    pub fn partial(r: *const Request) ?Io.Operation.Result {
        return switch (r.operation) {
            .net_send => if (r.sent == 0) null else .{ .net_send = .{ null, r.sent } },
            else => null,
        };
    }

    fn prepareReceive(r: *Request, m: *net.IncomingMessage, buffer: []u8) void {
        r.read.len = 1;
        r.read.iovecs[0] = .{ .base = buffer.ptr, .len = buffer.len };
        r.address.any.family = linux.AF.UNSPEC; // in case the kernel has none to give
        r.message = .{
            .name = &r.address.any,
            .namelen = @sizeOf(Threaded.PosixAddress),
            .iov = &r.read.iovecs,
            .iovlen = 1,
            .control = if (m.control.len == 0) null else m.control.ptr,
            .controllen = @intCast(m.control.len),
            .flags = 0,
        };
    }

    fn finishReceive(r: *Request, m: *net.IncomingMessage, buffer: []u8, n: usize) void {
        const flags = r.message.flags;
        m.* = .{
            .from = Threaded.addressFromPosix(&r.address),
            // With `ReceiveFlags.trunc` the kernel reports the full length.
            .data = buffer[0..@min(n, buffer.len)],
            .control = m.control[0..@min(r.message.controllen, m.control.len)],
            .flags = .{
                .eor = flags & linux.MSG.EOR != 0,
                .trunc = flags & linux.MSG.TRUNC != 0,
                .ctrunc = flags & linux.MSG.CTRUNC != 0,
                .oob = flags & linux.MSG.OOB != 0,
                .errqueue = flags & linux.MSG.ERRQUEUE != 0,
            },
        };
    }

    /// After the first message, takes along those that have arrived already and
    /// fit. One that does not fit stays in the socket.
    fn receiveQueued(r: *Request, o: *Io.Operation.NetReceive) Io.Operation.NetReceive.Result {
        var count: usize = 1;
        if (o.flags.peek or o.flags.oob or o.message_buffer[0].flags.trunc) return .{ null, count };
        var used = o.message_buffer[0].data.len;
        while (count < o.message_buffer.len) : (count += 1) {
            const rest = o.data_buffer[used..];
            const next_len = linux.recvfrom(
                o.socket_handle,
                rest.ptr,
                0,
                linux.MSG.PEEK | linux.MSG.TRUNC | linux.MSG.DONTWAIT,
                null,
                null,
            );
            // An error is found again by the receive below.
            if (linux.errno(next_len) == .SUCCESS and next_len > rest.len) break;
            const m = &o.message_buffer[count];
            r.prepareReceive(m, rest);
            const rc = linux.recvmsg(
                o.socket_handle,
                &r.message,
                receiveFlags(o.flags) | linux.MSG.DONTWAIT,
            );
            switch (linux.errno(rc)) {
                .SUCCESS => {},
                .AGAIN, .INTR => break,
                else => |e| return .{ receiveError(e), count },
            }
            r.finishReceive(m, rest, rc);
            used += m.data.len;
        }
        return .{ null, count };
    }
};

/// Null for files without one, such as pipes.
fn positionOf(file: File) ?u64 {
    const rc = linux.lseek(file.handle, 0, linux.SEEK.CUR);
    return if (linux.errno(rc) == .SUCCESS) rc else null;
}

fn receiveFlags(flags: net.ReceiveFlags) u32 {
    var bits: u32 = 0;
    if (flags.oob) bits |= linux.MSG.OOB;
    if (flags.peek) bits |= linux.MSG.PEEK;
    if (flags.trunc) bits |= linux.MSG.TRUNC;
    return bits;
}

fn sendFlags(flags: net.SendFlags) u32 {
    var bits: u32 = linux.MSG.NOSIGNAL;
    if (flags.confirm) bits |= linux.MSG.CONFIRM;
    if (flags.dont_route) bits |= linux.MSG.DONTROUTE;
    if (flags.eor) bits |= linux.MSG.EOR;
    if (flags.oob) bits |= linux.MSG.OOB;
    if (flags.fastopen) bits |= linux.MSG.FASTOPEN;
    return bits;
}

// Results that mean "nothing happened, look at the reason".
pub fn isInterruption(raw: i32) bool {
    return switch (Ring.errnoOf(raw)) {
        .INTR, .CANCELED => true,
        else => false,
    };
}

fn readStreamingError(errno: linux.E) Io.Operation.FileReadStreaming.Error {
    return switch (errno) {
        .BADF => error.NotOpenForReading,
        .ACCES => error.AccessDenied,
        .AGAIN => error.WouldBlock,
        .IO => error.InputOutput,
        .ISDIR => error.IsDir,
        .NOBUFS, .NOMEM => error.SystemResources,
        .NOTCONN => error.SocketUnconnected,
        .CONNRESET => error.ConnectionResetByPeer,
        .INVAL, .FAULT => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

fn writeStreamingError(errno: linux.E) Io.Operation.FileWriteStreaming.Error {
    return switch (errno) {
        .BADF => error.NotOpenForWriting,
        .AGAIN => error.WouldBlock,
        .DQUOT => error.DiskQuota,
        .FBIG => error.FileTooBig,
        .IO => error.InputOutput,
        .NOSPC => error.NoSpaceLeft,
        .PERM => error.PermissionDenied,
        .PIPE => error.BrokenPipe,
        .BUSY => error.DeviceBusy,
        .NXIO => error.NoDevice,
        .TXTBSY => error.FileBusy,
        .ACCES => error.AccessDenied,
        .NOBUFS, .NOMEM => error.SystemResources,
        .INVAL, .FAULT, .DESTADDRREQ => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

fn netReadError(errno: linux.E) Io.Operation.NetRead.Error {
    return switch (errno) {
        .NOBUFS, .NOMEM => error.SystemResources,
        .NOTCONN, .PIPE => error.SocketUnconnected,
        .CONNRESET => error.ConnectionResetByPeer,
        .TIMEDOUT => error.ConnectionTimedOut,
        .NETDOWN => error.NetworkDown,
        .ACCES => error.AccessDenied,
        .BADF, .FAULT, .INVAL, .AGAIN => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

fn netWriteError(errno: linux.E) Io.Operation.NetWrite.Error {
    return switch (errno) {
        .ALREADY => error.FastOpenAlreadyInProgress,
        .CONNRESET => error.ConnectionResetByPeer,
        .NOBUFS, .NOMEM => error.SystemResources,
        .PIPE, .NOTCONN => error.SocketUnconnected,
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        .HOSTUNREACH => error.HostUnreachable,
        .NETUNREACH => error.NetworkUnreachable,
        .TIMEDOUT => error.ConnectionTimedOut,
        .NETDOWN => error.NetworkDown,
        .ACCES,
        .AGAIN,
        .BADF,
        .DESTADDRREQ,
        .FAULT,
        .INVAL,
        .ISCONN,
        .MSGSIZE,
        .NOTSOCK,
        .OPNOTSUPP,
        => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

fn receiveError(errno: linux.E) Io.Operation.NetReceive.Error {
    return switch (errno) {
        .NFILE => error.SystemFdQuotaExceeded,
        .MFILE => error.ProcessFdQuotaExceeded,
        .NOBUFS, .NOMEM => error.SystemResources,
        .NOTCONN, .PIPE => error.SocketUnconnected,
        .MSGSIZE => error.MessageOversize,
        .CONNRESET => error.ConnectionResetByPeer,
        .CONNREFUSED => error.PortUnreachable,
        .TIMEDOUT => error.ConnectionTimedOut,
        .NETDOWN => error.NetworkDown,
        .BADF, .FAULT, .INVAL, .NOTSOCK, .OPNOTSUPP => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

fn sendError(errno: linux.E) Io.Operation.NetSend.Error {
    return switch (errno) {
        .ACCES => error.AccessDenied,
        .ALREADY => error.FastOpenAlreadyInProgress,
        .CONNRESET => error.ConnectionResetByPeer,
        .CONNREFUSED => error.ConnectionRefused,
        .MSGSIZE => error.MessageOversize,
        .NOBUFS, .NOMEM => error.SystemResources,
        .PIPE, .NOTCONN => error.SocketUnconnected,
        .AFNOSUPPORT => error.AddressFamilyUnsupported,
        .HOSTUNREACH => error.HostUnreachable,
        .NETUNREACH => error.NetworkUnreachable,
        .TIMEDOUT => error.ConnectionTimedOut,
        .NETDOWN => error.NetworkDown,
        .BADF, .DESTADDRREQ, .FAULT, .INVAL, .ISCONN, .NOTSOCK, .OPNOTSUPP => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

/// `Io.Threaded` cannot write a header without data.
fn threadedData(data: []const []const u8) []const []const u8 {
    return if (data.len == 0) &.{""} else data;
}

/// Lets `Io.Threaded` do the work, on the calling thread.
pub fn operateBlocking(blocking: Io, operation: Io.Operation) Io.Cancelable!Io.Operation.Result {
    var adapted = operation;
    switch (adapted) {
        inline .file_write_streaming, .net_write => |*o| o.data = threadedData(o.data),
        else => {},
    }
    return blocking.vtable.operate(blocking.userdata, adapted);
}

// Slots

pub fn operate(userdata: ?*anyopaque, operation: Io.Operation) Io.Cancelable!Io.Operation.Result {
    const rt: *Runtime = .from(userdata);
    const blocking = rt.blocking;
    if (!rt.isOwner()) return operateBlocking(blocking, operation);
    const s = rt.current();
    try s.checkCancel();
    if (operation == .device_io_control) return offload.tryRun(
        rt,
        Io.Cancelable!Io.Operation.Result,
        blocking.vtable.operate,
        .{ blocking.userdata, operation },
    ) catch .{ .device_io_control = -@as(i32, @backingInt(linux.E.NOMEM)) };
    var request: Request = undefined;
    request.init(operation);
    while (true) {
        var sqe: linux.io_uring_sqe = undefined;
        switch (request.prepare(&sqe)) {
            .submit => {},
            .result => |result| return result,
        }
        const raw = s.perform(&sqe, null, .cancelable);
        if (isInterruption(raw)) {
            if (s.current.shouldCancel()) {
                // What was done already must be reported. The request stays
                // pending in that case.
                if (request.partial()) |result| return result;
                try s.checkCancel();
            }
            continue;
        }
        if (request.complete(raw)) |result| return result;
        if (s.current.shouldCancel()) return request.partial().?;
    }
}

/// The ring ignores the offset for files without positions, such as pipes, and
/// would transfer data. The system calls check that first, so a transfer of
/// nothing tells.
fn isSeekable(file: File, mode: enum { read, write }) bool {
    const rc = switch (mode) {
        .read => linux.preadv(file.handle, &[0]std.posix.iovec{}, 0, 0),
        .write => linux.pwritev(file.handle, &[0]std.posix.iovec_const{}, 0, 0),
    };
    return linux.errno(rc) != .SPIPE;
}

fn positional(rt: *Runtime, sqe: *const linux.io_uring_sqe) Io.Cancelable!i32 {
    const s = rt.current();
    while (true) {
        try s.checkCancel();
        const raw = s.perform(sqe, null, .cancelable);
        if (!isInterruption(raw)) return raw;
    }
}

pub fn fileReadPositional(
    userdata: ?*anyopaque,
    file: File,
    data: []const []u8,
    offset: u64,
) File.ReadPositionalError!usize {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner())
        return rt.blocking.vtable.fileReadPositional(rt.blocking.userdata, file, data, offset);
    var vector: ReadVector = undefined;
    vector.fill(data);
    if (vector.len == 0) return 0;
    if (offset > std.math.maxInt(i64) or !isSeekable(file, .read)) return error.Unseekable;
    var sqe: linux.io_uring_sqe = undefined;
    sqe.prep_readv(file.handle, vector.slice(), offset);
    const raw = try positional(rt, &sqe);
    return switch (Ring.errnoOf(raw)) {
        .SUCCESS => @intCast(raw),
        .BADF => error.NotOpenForReading,
        .ACCES => error.AccessDenied,
        .AGAIN => error.WouldBlock,
        .IO => error.InputOutput,
        .ISDIR => error.IsDir,
        .NOBUFS, .NOMEM => error.SystemResources,
        .NXIO, .SPIPE, .OVERFLOW => error.Unseekable,
        .INVAL, .FAULT => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}

pub fn fileWritePositional(
    userdata: ?*anyopaque,
    file: File,
    header: []const u8,
    data: []const []const u8,
    splat: usize,
    offset: u64,
) File.WritePositionalError!usize {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.fileWritePositional(
        rt.blocking.userdata,
        file,
        header,
        threadedData(data),
        splat,
        offset,
    );
    var vector: WriteVector = undefined;
    vector.fill(header, data, splat);
    if (vector.len == 0) return 0;
    if (offset > std.math.maxInt(i64) or !isSeekable(file, .write)) return error.Unseekable;
    var sqe: linux.io_uring_sqe = undefined;
    sqe.prep_writev(file.handle, vector.slice(), offset);
    const raw = try positional(rt, &sqe);
    return switch (Ring.errnoOf(raw)) {
        .SUCCESS => @intCast(raw),
        .NXIO, .SPIPE, .OVERFLOW => error.Unseekable,
        else => |e| writeStreamingError(e),
    };
}

pub fn fileSync(userdata: ?*anyopaque, file: File) File.SyncError!void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.fileSync(rt.blocking.userdata, file);
    var sqe: linux.io_uring_sqe = undefined;
    sqe.prep_fsync(file.handle, 0);
    return switch (Ring.errnoOf(try positional(rt, &sqe))) {
        .SUCCESS => {},
        .IO => error.InputOutput,
        .NOSPC => error.NoSpaceLeft,
        .DQUOT => error.DiskQuota,
        .ACCES => error.AccessDenied,
        .BADF, .INVAL, .ROFS => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}
