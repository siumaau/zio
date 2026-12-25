//! A thin layer over `linux.IoUring` that owns submission accounting.
//!
//! It guarantees three things the runtime depends on:
//! * `reserve(n)` makes room for `n` entries that enter the kernel in one
//!   submit, so a linked timeout is never separated from its operation.
//! * Every `Op` that is submitted is completed exactly once.
//! * Completions of helper requests (cancels, linked timeouts) carry
//!   `ignored` as user data, so they can never be taken for an `Op`.
const Ring = @This();

const std = @import("std");
const assert = std.debug.assert;
const linux = std.os.linux;
const Sqe = linux.io_uring_sqe;

uring: linux.IoUring,
/// Operations whose completion has not been reaped. Their `Op`, buffers and
/// descriptors must stay valid.
in_flight: usize = 0,
stats: Stats = .{},

/// User data of requests whose completion carries no information.
pub const ignored: u64 = 0;

/// Opcodes the runtime cannot work without. The newest are `FUTEX_WAIT` and
/// `WAITID`, both from Linux 6.7.
pub const required_opcodes = [_]linux.IORING_OP{
    .READV,      .WRITEV, .FSYNC,        .SENDMSG,      .RECVMSG,
    .TIMEOUT,    .ACCEPT, .ASYNC_CANCEL, .LINK_TIMEOUT, .CONNECT,
    .FUTEX_WAIT, .WAITID,
};

pub const max_entries = 1 << 15;

pub const Stats = struct {
    /// Number of times a submit was forced because the queue was full.
    forced_submits: u64 = 0,
    submitted_ops: u64 = 0,
    completed_ops: u64 = 0,
    cancels: u64 = 0,
};

/// Something waiting for one completion. It must not move or go away between
/// `submit` and the completion.
pub const Op = struct {
    state: enum { idle, in_flight, done } = .idle,
    result: i32 = undefined,
    flags: u32 = undefined,
    /// Called when the completion is reaped, on the scheduler thread.
    notify: *const fn (*Op) void,
    /// Not part of `in_flight` and `stats`, since it does not belong to any task.
    background: bool = false,

    pub fn userData(op: *Op) u64 {
        return @intFromPtr(op);
    }

    pub fn errno(op: *const Op) linux.E {
        assert(op.state == .done);
        return errnoOf(op.result);
    }
};

pub fn errnoOf(result: i32) linux.E {
    return if (result < 0) @fromBackingInt(@intCast(-result)) else .SUCCESS;
}

pub const InitError = error{
    /// The kernel lacks io_uring, one of the setup flags, or one of
    /// `required_opcodes`. Linux 6.7 has them all.
    IoUringUnsupported,
    /// io_uring is disabled by a sysctl or a sandbox.
    PermissionDenied,
    SystemResources,
    ProcessFdQuotaExceeded,
    SystemFdQuotaExceeded,
    Unexpected,
};

/// `entries` is rounded up to a power of two that the kernel accepts.
pub fn init(entries: u16) InitError!Ring {
    var params = std.mem.zeroInit(linux.io_uring_params, .{
        .flags = linux.IORING_SETUP_CLAMP |
            linux.IORING_SETUP_SUBMIT_ALL |
            linux.IORING_SETUP_COOP_TASKRUN |
            linux.IORING_SETUP_SINGLE_ISSUER |
            linux.IORING_SETUP_DEFER_TASKRUN,
    });
    var uring = linux.IoUring.init_params(
        std.math.ceilPowerOfTwo(u16, std.math.clamp(entries, 2, max_entries)) catch unreachable,
        &params,
    ) catch |err| return switch (err) {
        error.SystemOutdated, error.ArgumentsInvalid => error.IoUringUnsupported,
        error.PermissionDenied => error.PermissionDenied,
        error.SystemResources => error.SystemResources,
        error.ProcessFdQuotaExceeded => error.ProcessFdQuotaExceeded,
        error.SystemFdQuotaExceeded => error.SystemFdQuotaExceeded,
        else => error.Unexpected,
    };
    errdefer uring.deinit();
    const probe = uring.get_probe() catch return error.IoUringUnsupported;
    for (required_opcodes) |opcode| {
        if (!probe.is_supported(opcode)) return error.IoUringUnsupported;
    }
    return .{ .uring = uring };
}

pub fn deinit(ring: *Ring) void {
    if (ring.in_flight != 0) @panic("a batch with pending operations was not canceled");
    ring.uring.deinit();
    ring.* = undefined;
}

/// Makes room for `n` entries, submitting what is queued if there is none.
pub fn reserve(ring: *Ring, n: u32) void {
    assert(n <= ring.uring.sq.sqes.len);
    while (ring.free() < n) {
        ring.stats.forced_submits += 1;
        ring.enter(0);
        // Completions may be what the kernel is short of.
        if (ring.free() < n) ring.reap();
    }
}

fn free(ring: *Ring) u32 {
    const head = @atomicLoad(u32, ring.uring.sq.head, .acquire);
    const capacity: u32 = @intCast(ring.uring.sq.sqes.len);
    return capacity - (ring.uring.sq.sqe_tail -% head);
}

/// Queues `sqe` on behalf of `op`. Room must have been reserved.
pub fn submit(ring: *Ring, op: *Op, sqe: *const Sqe) void {
    assert(op.state != .in_flight);
    op.state = .in_flight;
    if (!op.background) {
        ring.in_flight += 1;
        ring.stats.submitted_ops += 1;
    }
    const entry = ring.uring.get_sqe() catch unreachable; // reserved
    entry.* = sqe.*;
    entry.user_data = op.userData();
}

/// Queues a request nobody waits for. Room must have been reserved.
fn submitIgnored(ring: *Ring, sqe: *const Sqe) void {
    const entry = ring.uring.get_sqe() catch unreachable; // reserved
    entry.* = sqe.*;
    entry.user_data = ignored;
    entry.flags |= linux.IOSQE_CQE_SKIP_SUCCESS;
}

pub const Deadline = struct {
    timespec: linux.kernel_timespec,
    /// `IORING_TIMEOUT_*`
    flags: u32,
};

/// Queues `sqe`, to be canceled by the kernel once `deadline` passes.
/// `deadline` must stay valid until `op` completes.
pub fn submitWithDeadline(ring: *Ring, op: *Op, sqe: *const Sqe, deadline: *const Deadline) void {
    ring.reserve(2);
    var linked = sqe.*;
    linked.flags |= linux.IOSQE_IO_LINK;
    ring.submit(op, &linked);
    var timeout: Sqe = undefined;
    timeout.prep_link_timeout(&deadline.timespec, deadline.flags);
    ring.submitIgnored(&timeout);
}

/// Asks the kernel to abandon `op`. The operation is over only when its own
/// completion arrives, which may still report success.
///
/// Requests are processed in submission order, so a later operation that
/// reuses the address of `op` cannot be hit by this request.
pub fn cancel(ring: *Ring, op: *Op) void {
    if (op.state != .in_flight) return;
    ring.reserve(1);
    // Reserving may have reaped the completion.
    if (op.state != .in_flight) return;
    ring.stats.cancels += 1;
    var sqe: Sqe = undefined;
    sqe.prep_cancel(op.userData(), 0);
    ring.submitIgnored(&sqe);
}

/// Submits what is queued, waits for at least `wait` completions unless a
/// signal arrives, and dispatches every completion available.
pub fn poll(ring: *Ring, wait: u32) void {
    if (wait == 0 or ring.uring.cq_ready() == 0) {
        ring.enter(wait);
    } else if (ring.uring.sq.sqe_head != ring.uring.sq.sqe_tail) {
        ring.enter(0);
    }
    ring.reap();
}

fn enter(ring: *Ring, wait: u32) void {
    ring.enterSome(ring.uring.flush_sq(), wait);
    ring.repairChain();
}

fn enterSome(ring: *Ring, to_submit: u32, wait: u32) void {
    _ = ring.uring.enter(to_submit, wait, linux.IORING_ENTER_GETEVENTS) catch |err| switch (err) {
        error.SignalInterrupt => {},
        // The caller reaps and tries again.
        error.CompletionQueueOvercommitted => {},
        error.SystemResources => std.Thread.yield() catch {},
        else => |e| std.debug.panic("io_uring_enter: {t}", .{e}),
    };
}

/// The kernel stops early when it runs out of memory. If that is between an
/// operation and its linked timeout, the operation goes on without a deadline,
/// and the timeout will be refused. End the operation instead, as if the
/// deadline had passed.
fn repairChain(ring: *Ring) void {
    const sq = &ring.uring.sq;
    const head = @atomicLoad(u32, sq.head, .acquire);
    if (head == sq.sqe_tail) return;
    const next = &sq.sqes[head & sq.mask];
    if (next.opcode != .LINK_TIMEOUT) return;
    const operation = &sq.sqes[(head -% 1) & sq.mask];
    next.prep_cancel(operation.user_data, 0);
    next.user_data = ignored;
    next.flags |= linux.IOSQE_CQE_SKIP_SUCCESS;
}

test repairChain {
    var ring: Ring = try .init(8);
    defer ring.deinit();
    const S = struct {
        fn notify(_: *Op) void {}
    };
    var op: Op = .{ .notify = S.notify };
    const word: u32 = 0;
    var sqe: Sqe = undefined;
    sqe.prep_rw(.FUTEX_WAIT, @bitCast(linux.FUTEX2_FLAGS{ .size = .U32, .private = true }), @intFromPtr(&word), 0, 0);
    sqe.addr3 = std.math.maxInt(u32);
    const deadline: Deadline = .{ .timespec = .{ .sec = 3600, .nsec = 0 }, .flags = 0 };
    ring.submitWithDeadline(&op, &sqe, &deadline);
    // As if the kernel had taken only the first of the two.
    _ = ring.uring.flush_sq();
    ring.enterSome(1, 0);
    ring.repairChain();
    while (op.state != .done) ring.poll(1);
    try std.testing.expectEqual(.CANCELED, op.errno());
}

pub fn reap(ring: *Ring) void {
    var buffer: [64]linux.io_uring_cqe = undefined;
    while (true) {
        const ready = ring.uring.cq_ready();
        if (ready == 0) return;
        const n = ring.uring.copy_cqes(&buffer, 0) catch return;
        for (buffer[0..n]) |*cqe| {
            if (cqe.user_data == ignored) continue;
            const op: *Op = @ptrFromInt(cqe.user_data);
            assert(op.state == .in_flight);
            if (!op.background) {
                ring.in_flight -= 1;
                ring.stats.completed_ops += 1;
            }
            op.result = cqe.res;
            op.flags = cqe.flags;
            op.state = .done;
            op.notify(op);
        }
    }
}
