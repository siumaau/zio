//! How other threads reach a scheduler: they post messages, which it runs on
//! its own thread before it looks for a fiber to run.
//!
//! A scheduler with something to do finds them without a system call by anyone.
//! Before it blocks, it announces that in `state` and looks at the mailbox once
//! more. A poster does it in the opposite order, so one of them sees the other.
//! The poster then changes `signal`, on which an operation in the ring waits.
const Mailbox = @This();

const std = @import("std");
const linux = std.os.linux;

const Futex = @import("Futex.zig");
const Offers = @import("Offers.zig");
const Ring = @import("Ring.zig");
const Scheduler = @import("Scheduler.zig");

/// The latest first.
head: std.atomic.Value(?*Message) = .init(null),
state: std.atomic.Value(State) = .init(.awake),
signal: std.atomic.Value(u32) = .init(0),
/// Waits for a change of `signal`.
op: Ring.Op = .{ .notify = notify, .background = true },

/// Whoever ends the sleep changes `signal`.
const State = enum(u8) {
    awake,
    asleep,
    /// To be awake, and to search for tasks. See `Offers`.
    summoned,
};

/// Part of something larger, which must stay valid until `run` is called.
pub const Message = struct {
    next: ?*Message = null,
    /// Called on the thread of the scheduler. It must not switch fibers. The
    /// message may be gone when it returns.
    run: *const fn (*Message, *Scheduler) void,
};

/// From any thread. The message may be gone afterwards. The mailbox must stay
/// until this returns, which can be after the message has arrived.
pub fn post(mailbox: *Mailbox, message: *Message) void {
    var head = mailbox.head.load(.monotonic);
    while (true) {
        message.next = head;
        head = mailbox.head.cmpxchgWeak(head, message, .seq_cst, .monotonic) orelse break;
    }
    _ = mailbox.rouse(.awake);
}

/// From any thread. It can be out of date at once.
pub fn isAsleep(mailbox: *const Mailbox) bool {
    return mailbox.state.load(.seq_cst) == .asleep;
}

/// From any thread. Returns false if the scheduler is not asleep.
pub fn wake(mailbox: *Mailbox) bool {
    return mailbox.rouse(.awake);
}

/// Like `wake`, but it also searches for tasks. See `Offers`.
pub fn summon(mailbox: *Mailbox) bool {
    return mailbox.rouse(.summoned);
}

fn rouse(mailbox: *Mailbox, state: State) bool {
    if (!mailbox.isAsleep()) return false;
    if (mailbox.state.cmpxchgStrong(.asleep, state, .seq_cst, .monotonic) != null) return false;
    _ = mailbox.signal.fetchAdd(1, .release);
    _ = Futex.wakeKernel(&mailbox.signal.raw, 1);
    return true;
}

/// Whether there are messages to run.
pub fn isPending(mailbox: *const Mailbox) bool {
    return mailbox.head.load(.monotonic) != null;
}

/// Runs the messages in the order in which they were posted.
pub inline fn drain(mailbox: *Mailbox, s: *Scheduler) void {
    if (mailbox.isPending()) mailbox.drainSome(s);
}

fn drainSome(mailbox: *Mailbox, s: *Scheduler) void {
    var next = mailbox.head.swap(null, .acquire);
    var list: ?*Message = null;
    while (next) |message| {
        next = message.next;
        message.next = list;
        list = message;
    }
    while (list) |message| {
        list = message.next;
        message.run(message, s);
    }
}

/// Blocks until something happens, unless there is something to do already.
/// Returns whether the scheduler was summoned.
pub fn sleep(mailbox: *Mailbox, s: *Scheduler) bool {
    if (mailbox.op.state != .in_flight) {
        // This may reap completions, so it comes before the checks below.
        s.ring.reserve(1);
        var sqe: linux.io_uring_sqe = undefined;
        Futex.prepWait(&sqe, &mailbox.signal.raw, mailbox.signal.load(.acquire));
        s.ring.submit(&mailbox.op, &sqe);
    }
    mailbox.state.store(.asleep, .seq_cst);
    if (mailbox.head.load(.seq_cst) == null and !s.hasReady() and !Offers.exist(s.runtime)) {
        s.switches = 0;
        s.ring.poll(1);
    }
    return mailbox.state.swap(.awake, .acq_rel) == .summoned;
}

/// Being awake is all that is needed.
fn notify(_: *Ring.Op) void {}

pub fn deinit(mailbox: *Mailbox, ring: *Ring) void {
    std.debug.assert(mailbox.head.load(.monotonic) == null);
    ring.cancel(&mailbox.op);
    while (mailbox.op.state == .in_flight) ring.poll(1);
}
