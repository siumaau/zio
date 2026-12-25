//! Timeouts, sleeping and futexes.
const std = @import("std");
const Io = std.Io;
const linux = std.os.linux;

const Ring = @import("Ring.zig");
const Runtime = @import("Runtime.zig");
const Scheduler = @import("Scheduler.zig");

/// The kernel waits on the real, boot and monotonic clocks. The CPU clocks do
/// not advance while everything is parked, so a timeout on one of them is
/// taken as that much monotonic time.
pub fn deadlineFrom(rt: *Runtime, timeout: Io.Timeout) ?Ring.Deadline {
    const raw: i96, const clock: Io.Clock, const absolute = switch (timeout) {
        .none => return null,
        .duration => |d| .{ d.raw.nanoseconds, d.clock, false },
        .deadline => |d| .{ d.raw.nanoseconds, d.clock, true },
    };
    const flags: u32 = switch (clock) {
        .real => linux.IORING_TIMEOUT_REALTIME,
        .boot => linux.IORING_TIMEOUT_BOOTTIME,
        .awake => 0,
        .cpu_process, .cpu_thread => {
            const remaining = if (absolute) raw - now(rt, clock).nanoseconds else raw;
            return .{ .timespec = timespecFrom(remaining), .flags = 0 };
        },
    };
    return .{
        .timespec = timespecFrom(raw),
        .flags = flags | if (absolute) @as(u32, linux.IORING_TIMEOUT_ABS) else 0,
    };
}

/// Times before the epoch of the clock have passed already.
fn timespecFrom(nanoseconds: i96) linux.kernel_timespec {
    const clamped = std.math.clamp(nanoseconds, 0, std.math.maxInt(i64));
    return .{
        .sec = @intCast(@divFloor(clamped, std.time.ns_per_s)),
        .nsec = @intCast(@mod(clamped, std.time.ns_per_s)),
    };
}

fn now(rt: *Runtime, clock: Io.Clock) Io.Timestamp {
    return Io.Timestamp.now(rt.blocking, clock);
}

pub fn sleep(userdata: ?*anyopaque, timeout: Io.Timeout) Io.Cancelable!void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.sleep(rt.blocking.userdata, timeout);
    const s = &rt.scheduler;
    try s.checkCancel();
    // Interruptions must not start the full duration over.
    const target = timeout.toTimestamp(rt.blocking) orelse Io.Clock.Timestamp{
        .raw = .{ .nanoseconds = std.math.maxInt(i64) },
        .clock = .awake,
    };
    while (true) {
        const deadline = deadlineFrom(rt, .{ .deadline = target }).?;
        var sqe: linux.io_uring_sqe = undefined;
        sqe.prep_timeout(&deadline.timespec, 0, deadline.flags);
        const result = s.perform(&sqe, null, .cancelable);
        switch (Ring.errnoOf(result)) {
            .TIME => switch (target.clock) {
                .real, .boot, .awake => return,
                .cpu_process, .cpu_thread => {
                    if (now(rt, target.clock).nanoseconds >= target.raw.nanoseconds) return;
                    // Reading the clock costs less CPU time than is missing.
                    // Do not spin until it adds up.
                    try sleep(rt, .{ .duration = .{ .raw = .fromMilliseconds(1), .clock = .awake } });
                },
            },
            else => {},
        }
        try s.checkCancel();
    }
}

const futex_flags: linux.FUTEX2_FLAGS = .{ .size = .U32, .private = true };

fn prepFutexWait(sqe: *linux.io_uring_sqe, ptr: *const u32, expected: u32) void {
    sqe.prep_rw(.FUTEX_WAIT, @bitCast(futex_flags), @intFromPtr(ptr), 0, expected);
    sqe.addr3 = std.math.maxInt(u32); // matches any waker
}

pub fn futexWait(
    userdata: ?*anyopaque,
    ptr: *const u32,
    expected: u32,
    timeout: Io.Timeout,
) Io.Cancelable!void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner())
        return rt.blocking.vtable.futexWait(rt.blocking.userdata, ptr, expected, timeout);
    const s = &rt.scheduler;
    try s.checkCancel();
    const deadline = deadlineFrom(rt, timeout);
    var sqe: linux.io_uring_sqe = undefined;
    prepFutexWait(&sqe, ptr, expected);
    const result = s.perform(&sqe, if (deadline) |*d| d else null, .cancelable);
    switch (Ring.errnoOf(result)) {
        // Woken up, or the value was a different one. A cancel request that
        // came too late waits for the next cancelation point.
        .SUCCESS, .AGAIN => {},
        // Canceled by a request or by the deadline. The latter is an ordinary
        // return: callers check the clock.
        else => try s.checkCancel(),
    }
}

pub fn futexWaitUncancelable(userdata: ?*anyopaque, ptr: *const u32, expected: u32) void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner())
        return rt.blocking.vtable.futexWaitUncancelable(rt.blocking.userdata, ptr, expected);
    waitFutex(&rt.scheduler, ptr, expected);
}

/// Not a cancelation point.
pub fn waitFutex(s: *Scheduler, ptr: *const u32, expected: u32) void {
    var sqe: linux.io_uring_sqe = undefined;
    prepFutexWait(&sqe, ptr, expected);
    _ = s.perform(&sqe, null, .uncancelable);
}

/// Uses the system call on every thread. A wait that is queued in the ring but
/// not submitted yet cannot be missed: it compares the value when it is
/// submitted, as if the waiter had called later.
pub fn futexWake(userdata: ?*anyopaque, ptr: *const u32, max_waiters: u32) void {
    _ = userdata;
    if (max_waiters == 0) return; // the kernel would wake one
    _ = linux.futex_3arg(
        ptr,
        .{ .cmd = .WAKE, .private = true },
        @min(max_waiters, std.math.maxInt(i32)),
    );
}
