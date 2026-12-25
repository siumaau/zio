//! Tasks of one worker that have not started. Unlike the others, they can
//! still move, so a worker without anything to do takes some of them.
//!
//! Waking a thread takes longer than a small task, so the worker with the tasks
//! does not wake one for each. It summons a single other worker, and not even that
//! while one that was summoned is still searching. A worker that found several
//! tasks summons the next. This is how the scheduler of Go does it.
//!
//! No worker goes to sleep while there are offers, but searches until it has some
//! or there are none: it announces that it sleeps, and then looks at all of them.
//! A worker that makes an offer does it in the opposite order, so one sees the
//! other.
const Offers = @This();

const std = @import("std");
const Io = std.Io;

const Runtime = @import("Runtime.zig");
const Scheduler = @import("Scheduler.zig");
const Fiber = Scheduler.Fiber;

/// Protects the queue, and the home and cancel state of the tasks in it. Never
/// held together with another lock.
mutex: Io.Mutex = .init,
queue: Scheduler.Queue = .{},
/// Changes under the lock.
len: std.atomic.Value(usize) = .init(0),

/// Moving a task means to touch its stack, so do not hold the lock for too many.
const max_taken = 64;

/// How often a summoned worker looks at all others before it gives up.
const summoned_rounds = 4;

/// For how many rounds a worker leaves offers to one that has fewer tasks, which
/// may still be waking up. That takes some 50 microseconds.
const reserved_rounds = 1000;

pub fn isEmpty(o: *const Offers) bool {
    return o.len.load(.monotonic) == 0;
}

/// Adds tasks whose home is the worker already.
fn add(o: *Offers, blocking: Io, list: Scheduler.Queue, count: usize) void {
    o.mutex.lockUncancelable(blocking);
    defer o.mutex.unlock(blocking);
    o.queue.append(list);
    o.len.store(o.len.load(.monotonic) + count, .seq_cst);
}

/// Offers a task that is ready to start. It may be gone afterwards.
pub fn offer(s: *Scheduler, f: *Fiber) void {
    f.state = .offered;
    addOne(s, f);
    summon(s);
}

fn addOne(s: *Scheduler, f: *Fiber) void {
    var list: Scheduler.Queue = .{};
    list.push(f);
    s.offers.add(s.runtime.blocking, list, 1);
}

/// The oldest one that is to run here, now. If this worker has more tasks than
/// another one, that is offered the task first. Tasks that only compute end before
/// it comes to that, and those that wait are spread while they can still move.
pub fn pop(s: *Scheduler) ?*Fiber {
    const o = &s.offers;
    const blocking = s.runtime.blocking;
    while (!o.isEmpty()) {
        const f = f: {
            o.mutex.lockUncancelable(blocking);
            defer o.mutex.unlock(blocking);
            const f = o.queue.pop() orelse return null;
            o.len.store(o.len.load(.monotonic) - 1, .monotonic);
            // Not offered anymore, so it stays unless it is sent away below.
            f.state = .ready;
            break :f f;
        };
        const task: *Scheduler.Task = .of(f);
        const home = if (task.sent) s else s.place();
        if (home == s) {
            s.addLoad(1);
            return f;
        }
        // The other worker may be busy with a long computation, so it does not have
        // to run the task: any worker can take it, also this one if it has nothing
        // else to do. Whoever does keeps it.
        task.sent = true;
        f.state = .offered;
        f.moveTo(home);
        addOne(home, f);
        if (!home.mailbox.wake()) summon(s);
    }
    return null;
}

/// Moves half of the offers of another worker to this one.
fn take(s: *Scheduler, from: *Scheduler) bool {
    const blocking = s.runtime.blocking;
    const o = &from.offers;
    var list: Scheduler.Queue = .{};
    var count: usize = 0;
    {
        if (!o.mutex.tryLock()) return false;
        defer o.mutex.unlock(blocking);
        const len = o.len.load(.monotonic);
        const wanted = @min(len - len / 2, max_taken);
        while (count < wanted) : (count += 1) {
            const f = o.queue.pop().?;
            f.moveTo(s);
            list.push(f);
        }
        o.len.store(len - count, .monotonic);
    }
    if (count == 0) return false;
    // None is bound to this worker before `pop`, which runs it at once. Otherwise
    // it could be stuck behind another one that computes for a long time.
    s.offers.add(blocking, list, count);
    return true;
}

/// Whether any worker has tasks to offer. To be called after the announcement
/// that this one is asleep.
pub fn exist(rt: *Runtime) bool {
    if (!rt.complete.load(.seq_cst)) return false;
    for (0..rt.workers.len + 1) |i| {
        if (rt.schedulerAt(i).offers.len.load(.seq_cst) != 0) return true;
    }
    return false;
}

/// Looks for something to do at the other workers, after a sleep.
pub fn search(s: *Scheduler, summoned: bool) void {
    const rt = s.runtime;
    if (!summoned and s.hasReady()) return;
    if (!rt.complete.load(.seq_cst)) return;
    const n = rt.workers.len + 1;
    var round: usize = 0;
    const found = found: while (true) : (round += 1) {
        var reserved = false;
        const start = s.randomWorker();
        for (0..n) |i| {
            const other = rt.schedulerAt((start + i) % n);
            if (other == s or other.offers.isEmpty()) continue;
            if (round < reserved_rounds and s.hasMoreThan(other)) {
                reserved = true;
                continue;
            }
            if (take(s, other)) break :found true;
        }
        // The rest is for others to deal with if there is something to do here.
        if (s.hasReady() or s.mailbox.isPending()) break false;
        if (!reserved and (!summoned or round + 1 >= summoned_rounds)) break false;
        std.atomic.spinLoopHint();
    };
    if (summoned) _ = rt.searching.fetchSub(1, .seq_cst);
    // Workers that made offers during the search relied on it. This one sees them
    // before it sleeps, but it may have other things to do first.
    if ((found or s.hasReady()) and exist(rt)) summon(s);
}

/// Wakes a worker, so that it searches, unless one is searching already. To be
/// called after making an offer: whoever goes to sleep later sees that.
fn summon(s: *Scheduler) void {
    const rt = s.runtime;
    while (rt.searching.load(.seq_cst) == 0) {
        const other = sleeper(s) orelse return;
        if (rt.searching.cmpxchgStrong(0, 1, .seq_cst, .monotonic) != null) return;
        if (other.mailbox.summon()) return; // it ends the search
        // Somebody else woke it. Meanwhile others may have relied on this search,
        // so look for another one.
        _ = rt.searching.fetchSub(1, .seq_cst);
    }
}

fn sleeper(s: *Scheduler) ?*Scheduler {
    const n = s.runtime.workers.len + 1;
    const start = s.randomWorker();
    for (0..n) |i| {
        const other = s.runtime.schedulerAt((start + i) % n);
        if (other != s and other.mailbox.isAsleep()) return other;
    }
    return null;
}
