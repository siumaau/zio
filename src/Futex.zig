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
//! 3. Another thread hands the waiters it has unlinked over in `remote`, and
//!    changes `signal`, on which an operation in the ring waits. A `Waiter` is on
//!    the stack of its fiber, which does not go on before `delivered`.
const Futex = @This();

const std = @import("std");
const Io = std.Io;
const assert = std.debug.assert;
const linux = std.os.linux;

const Ring = @import("Ring.zig");
const Scheduler = @import("Scheduler.zig");

buckets: [bucket_count]Bucket = @splat(.{}),
/// Fibers waiting here. For the owner thread only.
waiting: usize = 0,
/// Waiters unlinked by other threads, the latest first.
remote: std.atomic.Value(?*Waiter) = .init(null),
/// Changes after `remote` stops being empty.
signal: std.atomic.Value(u32) = .init(0),
/// Waits for a change of `signal`.
op: Ring.Op = .{ .notify = notify, .background = true },
/// For locks, which are held for a few instructions only.
blocking: Io,

const bucket_count = 1 << 9;
const bucket_shift = 64 - 9;

const Bucket = struct {
    mutex: Io.Mutex = .init,
    /// Changed at any time, but incremented under the lock.
    kernel_waiters: std.atomic.Value(u32) = .init(0),
    /// Decides whether fibers or waiters in the kernel are woken first. By
    /// chance, so that no order of wakes makes either kind starve.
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
    /// For the owner thread only.
    delivered: bool = false,

    fn deliver(w: *Waiter, s: *Scheduler) void {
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
    var waiter: Waiter = .{ .address = @intFromPtr(ptr), .fiber = self };
    bucket.mutex.lockUncancelable(f.blocking);
    if (@atomicLoad(u32, ptr, .acquire) != expected) {
        bucket.mutex.unlock(f.blocking);
        return true;
    }
    bucket.append(&waiter);
    bucket.mutex.unlock(f.blocking);
    f.waiting += 1;
    defer f.waiting -= 1;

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
pub fn wake(f: *Futex, s: *Scheduler, ptr: *const u32, max_waiters: u32) void {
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

    if (first) |list| if (s.isOwner()) deliverAll(s, list) else f.handOver(list);
    if (in_kernel and left != 0) _ = wakeKernel(ptr, left);
}

fn deliverAll(s: *Scheduler, list: *Waiter) void {
    var next: ?*Waiter = list;
    while (next) |w| {
        next = w.next;
        w.deliver(s);
    }
}

/// Passes waiters to the owner thread. They must not be touched afterwards.
fn handOver(f: *Futex, list: *Waiter) void {
    // `remote` is in reverse order.
    var reversed: ?*Waiter = null;
    var next: ?*Waiter = list;
    while (next) |w| {
        next = w.next;
        w.next = reversed;
        reversed = w;
    }
    var head = f.remote.load(.monotonic);
    while (true) {
        list.next = head;
        head = f.remote.cmpxchgWeak(head, reversed, .release, .monotonic) orelse break;
    }
    // Whoever made it non-empty tells the owner.
    if (head != null) return;
    _ = f.signal.fetchAdd(1, .release);
    _ = wakeKernel(&f.signal.raw, 1);
}

/// Delivers what other threads have handed over.
fn receive(f: *Futex, s: *Scheduler) void {
    if (f.remote.load(.monotonic) == null) return;
    var next = f.remote.swap(null, .acquire);
    var list: ?*Waiter = null;
    while (next) |w| {
        next = w.next;
        w.next = list;
        list = w;
    }
    if (list) |l| deliverAll(s, l);
}

/// Must be called before looking for a fiber to run, and no completion may be
/// reaped before the thread blocks.
pub inline fn listen(f: *Futex, s: *Scheduler) void {
    if (f.waiting != 0 and f.op.state != .in_flight) f.startListening(s);
}

fn startListening(f: *Futex, s: *Scheduler) void {
    s.ring.reserve(1);
    var sqe: linux.io_uring_sqe = undefined;
    prepWait(&sqe, &f.signal.raw, f.signal.load(.acquire));
    s.ring.submit(&f.op, &sqe);
    // Whatever comes from now on changes `signal`.
    f.receive(s);
}

fn notify(op: *Ring.Op) void {
    const f: *Futex = @fieldParentPtr("op", op);
    f.receive(@fieldParentPtr("futex", f));
}

pub fn deinit(f: *Futex, s: *Scheduler) void {
    assert(f.waiting == 0);
    s.ring.cancel(&f.op);
    while (f.op.state == .in_flight) s.ring.poll(1);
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
