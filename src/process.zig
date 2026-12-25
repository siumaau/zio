//! Waiting for child processes, and the lock on standard error.
const std = @import("std");
const Io = std.Io;
const Child = std.process.Child;
const linux = std.os.linux;

const Ring = @import("Ring.zig");
const Runtime = @import("Runtime.zig");

/// Waits in the ring without collecting the child, then collects it with a
/// call that returns at once. If the wait is canceled the child is untouched
/// and can still be waited for or killed.
pub fn childWait(userdata: ?*anyopaque, child: *Child) Child.WaitError!Child.Term {
    const rt: *Runtime = .from(userdata);
    const blocking = rt.blocking;
    if (!rt.isOwner()) return blocking.vtable.childWait(blocking.userdata, child);
    const s = rt.current();
    while (true) {
        try s.checkCancel();
        var info: linux.siginfo_t = undefined;
        var sqe: linux.io_uring_sqe = undefined;
        sqe.prep_waitid(.PID, child.id.?, &info, linux.W.EXITED | linux.W.NOWAIT, 0);
        switch (Ring.errnoOf(s.perform(&sqe, null, .cancelable))) {
            .SUCCESS => break,
            .INTR, .CANCELED => {},
            else => break, // reported by the call below
        }
    }
    return blocking.vtable.childWait(blocking.userdata, child);
}

/// `Io.Threaded` lets the thread that holds the lock take it again. Tasks
/// may share one, so they are told apart here first.
pub const StderrLock = struct {
    mutex: Io.Mutex = .init,
    /// Changed by the holder only.
    owner: std.atomic.Value(?*anyopaque) = .init(null),
    depth: usize = 0,
};

/// How often to look again while a thread outside the runtime has the lock.
const retry_interval: Io.Duration = .fromMilliseconds(1);

pub fn lockStderr(userdata: ?*anyopaque, mode: ?Io.Terminal.Mode) Io.Cancelable!Io.LockedStderr {
    const rt: *Runtime = .from(userdata);
    const blocking = rt.blocking;
    if (!rt.isOwner()) return blocking.vtable.lockStderr(blocking.userdata, mode);
    const lock = &rt.stderr;
    const self = rt.current().current;
    if (lock.owner.load(.monotonic) != @as(*anyopaque, self)) {
        try lock.mutex.lock(rt.io());
        lock.owner.store(self, .monotonic);
    }
    errdefer release(rt);
    lock.depth += 1;
    errdefer lock.depth -= 1;
    while (true) {
        if (try blocking.vtable.tryLockStderr(blocking.userdata, mode)) |locked| return locked;
        try rt.io().sleep(retry_interval, .awake);
    }
}

pub fn tryLockStderr(userdata: ?*anyopaque, mode: ?Io.Terminal.Mode) Io.Cancelable!?Io.LockedStderr {
    const rt: *Runtime = .from(userdata);
    const blocking = rt.blocking;
    if (!rt.isOwner()) return blocking.vtable.tryLockStderr(blocking.userdata, mode);
    try rt.current().checkCancel();
    const lock = &rt.stderr;
    const self = rt.current().current;
    if (lock.owner.load(.monotonic) != @as(*anyopaque, self)) {
        if (!lock.mutex.tryLock()) return null;
        lock.owner.store(self, .monotonic);
    }
    defer release(rt);
    const locked = try blocking.vtable.tryLockStderr(blocking.userdata, mode) orelse return null;
    lock.depth += 1;
    return locked;
}

pub fn unlockStderr(userdata: ?*anyopaque) void {
    const rt: *Runtime = .from(userdata);
    rt.blocking.vtable.unlockStderr(rt.blocking.userdata);
    if (!rt.isOwner()) return;
    rt.stderr.depth -= 1;
    release(rt);
}

/// Lets go of the lock unless it is still held at an outer level.
fn release(rt: *Runtime) void {
    if (rt.stderr.depth != 0) return;
    rt.stderr.owner.store(null, .monotonic);
    rt.stderr.mutex.unlock(rt.io());
}
