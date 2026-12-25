//! Futexes whose waiters are fibers, kept in a table instead of the kernel, so
//! that waking a fiber of the same runtime usually takes no system call.
//!
//! The kernel still keeps two kinds of waiters: other threads, and fibers with
//! a timeout. Each bucket counts them, and a wake asks the kernel only if there
//! are any. Buckets have locks because every thread may wake fibers:
//!
//! 1. A waiter checks the value after it has taken the lock, and the waker has
//!    changed the value before it takes the lock. So either the waiter sees the
//!    new value, or the waker sees the waiter or its count.
//! 2. Whoever unlinks a waiter under the lock decides its fate: a waker, or the
//!    fiber itself when it is canceled. A wake is therefore never lost to a
//!    fiber that reports `error.Canceled`.
//! 3. A waiter is on the stack of its fiber, which does not go on before
//!    `delivered`. This is set on the thread of the fiber, for which other threads
//!    post the waiter to its scheduler.
const Futex = @This();

const std = @import("std");
const Io = std.Io;
const assert = std.debug.assert;
const linux = std.os.linux;

const Mailbox = @import("Mailbox.zig");
const Scheduler = @import("Scheduler.zig");

buckets: [bucket_count]Bucket = @splat(.{}),
/// For locks, which are held for a few instructions only.
blocking: Io,

const bucket_count = 1 << 9;
const bucket_shift = 64 - 9;

/// A task that unlocks a mutex and locks it again gives those it woke no chance
/// on the same thread. So after this many waits in a row for the same address,
/// whoever wakes a task gives way to it.
const patience = 16;

const Bucket = struct {
    mutex: Io.Mutex = .init,
    /// Changed at any time, but incremented under the lock.
    kernel_waiters: std.atomic.Value(u32) = .init(0),
    /// Decides whether fibers or waiters in the kernel are woken first. By
    /// chance, so that a regular order of wakes does not make either kind starve.
    random: u32 = 0,
    head: ?*Waiter = null,
    tail: ?*Waiter = null,

    fn flipCoin(b: *Bucket) bool {
        b.random = b.random *% 1664525 +% 1013904223;
        return b.random >> 31 != 0;
    }

    fn append(b: *Bucket, w: *Waiter) void {
        w.previous = b.tail;
        if (b.tail) |tail| tail.next = w else b.head = w;
        b.tail = w;
    }

    fn unlink(b: *Bucket, w: *Waiter) void {
        assert(w.linked);
        w.linked = false;
        if (w.previous) |previous| previous.next = w.next else b.head = w.next;
        if (w.next) |next| next.previous = w.previous else b.tail = w.previous;
        w.next = null;
    }
};

const Waiter = struct {
    address: usize,
    fiber: *Scheduler.Fiber,
    /// Protected by the lock.
    linked: bool = true,
    previous: ?*Waiter = null,
    /// In the bucket, and then in the list of those woken together.
    next: ?*Waiter = null,
    /// For the thread of the fiber only.
    delivered: bool = false,
    message: Mailbox.Message = .{ .run = receive },
    /// See `patience`.
    impatient: bool,

    /// It must not be touched afterwards.
    fn deliver(w: *Waiter) void {
        const home = w.fiber.home;
        if (home.isCurrent()) receive(&w.message, home) else home.mailbox.post(&w.message);
    }

    fn receive(message: *Mailbox.Message, s: *Scheduler) void {
        const w: *Waiter = @fieldParentPtr("message", message);
        w.delivered = true;
        s.wake(w.fiber);
    }
};

fn bucketOf(f: *Futex, ptr: *const u32) *Bucket {
    const hash = (@as(u64, @intFromPtr(ptr)) >> 2) *% 0x9e3779b97f4a7c15;
    return &f.buckets[@intCast(hash >> bucket_shift)];
}

/// Suspends the current fiber until a wake. Returns false if a cancel request
/// ended the wait.
pub fn wait(
    f: *Futex,
    s: *Scheduler,
    ptr: *const u32,
    expected: u32,
    interruptible: Scheduler.Interruptible,
) bool {
    const self = s.current;
    const bucket = f.bucketOf(ptr);
    if (self.futex_address != @intFromPtr(ptr)) {
        self.futex_address = @intFromPtr(ptr);
        self.futex_waits = 0;
    }
    self.futex_waits +%= 1;
    var waiter: Waiter = .{
        .address = @intFromPtr(ptr),
        .fiber = self,
        .impatient = self.futex_waits % patience == 0,
    };
    bucket.mutex.lockUncancelable(f.blocking);
    if (@atomicLoad(u32, ptr, .acquire) != expected) {
        bucket.mutex.unlock(f.blocking);
        return true;
    }
    bucket.append(&waiter);
    bucket.mutex.unlock(f.blocking);

    const outer = self.waiting;
    defer self.waiting = outer;
    if (interruptible == .cancelable and self.cancel.protection == .unblocked) self.waiting = .wake;
    while (!waiter.delivered) {
        if (interruptible == .cancelable and self.shouldCancel()) {
            bucket.mutex.lockUncancelable(f.blocking);
            defer bucket.mutex.unlock(f.blocking);
            if (waiter.linked) {
                bucket.unlink(&waiter);
                return false;
            }
            // Another thread has just woken it.
        }
        s.park();
    }
    return true;
}

/// Announces a waiter in the kernel, which must not check the value before.
pub fn enterKernel(f: *Futex, ptr: *const u32) void {
    const bucket = f.bucketOf(ptr);
    bucket.mutex.lockUncancelable(f.blocking);
    defer bucket.mutex.unlock(f.blocking);
    _ = bucket.kernel_waiters.fetchAdd(1, .monotonic);
}

pub fn leaveKernel(f: *Futex, ptr: *const u32) void {
    _ = f.bucketOf(ptr).kernel_waiters.fetchSub(1, .monotonic);
}

/// From any thread.
pub fn wake(f: *Futex, ptr: *const u32, max_waiters: u32) void {
    var left = max_waiters;
    if (left == 0) return;
    const bucket = f.bucketOf(ptr);
    bucket.mutex.lockUncancelable(f.blocking);
    var in_kernel = bucket.kernel_waiters.load(.monotonic) != 0;
    if (in_kernel and bucket.flipCoin()) {
        bucket.mutex.unlock(f.blocking);
        left -= wakeKernel(ptr, left);
        if (left == 0) return;
        in_kernel = false;
        bucket.mutex.lockUncancelable(f.blocking);
    }
    var first: ?*Waiter = null;
    var last: ?*Waiter = null;
    var next = bucket.head;
    while (next) |w| {
        if (left == 0) break;
        next = w.next;
        if (w.address != @intFromPtr(ptr)) continue;
        bucket.unlink(w);
        if (last) |l| l.next = w else first = w;
        last = w;
        left -= 1;
    }
    bucket.mutex.unlock(f.blocking);

    var give_way: ?*Scheduler = null;
    while (first) |w| {
        first = w.next;
        if (w.impatient and w.fiber.home.isCurrent()) give_way = w.fiber.home;
        w.deliver();
    }
    if (in_kernel and left != 0) _ = wakeKernel(ptr, left);
    if (give_way) |s| s.yield();
}

pub fn prepWait(sqe: *linux.io_uring_sqe, ptr: *const u32, expected: u32) void {
    const flags: linux.FUTEX2_FLAGS = .{ .size = .U32, .private = true };
    sqe.prep_rw(.FUTEX_WAIT, @bitCast(flags), @intFromPtr(ptr), 0, expected);
    sqe.addr3 = std.math.maxInt(u32); // matches any waker
}

/// Returns how many it woke. A wait that is queued in the ring but not
/// submitted yet cannot be missed: it compares the value when it is submitted,
/// as if the waiter had called later.
pub fn wakeKernel(ptr: *const u32, max_waiters: u32) u32 {
    const rc = linux.futex_3arg(
        ptr,
        .{ .cmd = .WAKE, .private = true },
        @min(max_waiters, std.math.maxInt(i32)),
    );
    return if (linux.errno(rc) == .SUCCESS) @intCast(rc) else 0;
}
