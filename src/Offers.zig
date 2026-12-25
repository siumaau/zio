//! Tasks of one worker that have not started. Unlike the others, they can
//! still move, so a worker without anything to do takes some of them.
//!
//! Waking a thread takes longer than a small task, so the worker with the tasks
//! does not wake one for each. It summons a single other worker, and not even that
//! while one that was summoned is still searching, unless it sends a task to a
//! certain one. A worker that found several
//! tasks summons the next. This is how the scheduler of Go does it.
//!
//! A worker that sees offers does not go to sleep, but searches until it has some
//! or there are none. It cannot miss them: it announces that it sleeps, and then looks at all of them.
//! A worker that makes an offer does it in the opposite order, so one sees the
//! other.
const Offers = @This();

const std = @import("std");
const Io = std.Io;

const Runtime = @import("Runtime.zig");
const Scheduler = @import("Scheduler.zig");
const Fiber = Scheduler.Fiber;

/// Protects the queue, and the home and cancel state of offered tasks. It may be
/// locked while holding the lock of a group, but not the other way around.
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
    std.debug.assert(f.offered);
    addOne(s, f);
    summon(s);
}

fn addOne(s: *Scheduler, f: *Fiber) void {
    var list: Scheduler.Queue = .{};
    list.push(f);
    s.offers.add(s.runtime.blocking, list, 1);
}

/// Decides where an offered task runs, with the lock of its home, after it was
/// taken from the queue. If this worker has more tasks than another one, that is
/// offered it first. Tasks that only compute end before it comes to that, and
/// those that wait are spread while they can still move.
///
/// The other worker may be busy with a long computation, so it does not have to
/// run the task: any worker can take it, also this one if it has nothing else to
/// do. Whoever does keeps it.
fn choose(s: *Scheduler, f: *Fiber) *Scheduler {
    const task: *Scheduler.Task = .of(f);
    const home = if (task.sent) s else s.place();
    if (home == s) {
        f.offered = false;
        f.state = .ready;
        s.addLoad(1);
    } else task.sent = true;
    f.moveTo(home);
    return home;
}

fn send(s: *Scheduler, home: *Scheduler, f: *Fiber) void {
    addOne(home, f);
    // Not just woken: it may have other things to do, and then has to summon the
    // next one.
    _ = s.runtime.searching.fetchAdd(1, .seq_cst);
    if (home.mailbox.summon()) return;
    _ = s.runtime.searching.fetchSub(1, .seq_cst);
    summon(s);
}

/// The oldest one that is to run here. The caller has to run it at once:
/// otherwise it could be stuck behind another one that computes for a long time.
pub fn pop(s: *Scheduler) ?*Fiber {
    const o = &s.offers;
    const blocking = s.runtime.blocking;
    while (!o.isEmpty()) {
        const f, const home = taken: {
            o.mutex.lockUncancelable(blocking);
            defer o.mutex.unlock(blocking);
            const f = o.queue.pop() orelse return null;
            o.len.store(o.len.load(.monotonic) - 1, .monotonic);
            break :taken .{ f, choose(s, f) };
        };
        if (home == s) return f;
        send(s, home, f);
    }
    return null;
}

/// Moves half of the offers of another worker to this one. Returns one of them
/// to run at once. That one is settled right away, so that workers cannot take it
/// from each other forever.
fn take(s: *Scheduler, from: *Scheduler) ?*Fiber {
    const blocking = s.runtime.blocking;
    const o = &from.offers;
    var rest: Scheduler.Queue = .{};
    var count: usize = 0;
    const f, const home = taken: {
        if (!o.mutex.tryLock()) return null;
        defer o.mutex.unlock(blocking);
        const f = o.queue.pop() orelse return null;
        const len = o.len.load(.monotonic);
        const wanted = @min(len - len / 2, max_taken);
        count = 1;
        while (count < wanted) : (count += 1) {
            const other = o.queue.pop().?;
            other.moveTo(s);
            rest.push(other);
        }
        o.len.store(len - count, .monotonic);
        break :taken .{ f, choose(s, f) };
    };
    if (count > 1) s.offers.add(blocking, rest, count - 1);
    if (home == s) return f;
    send(s, home, f);
    return pop(s);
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

/// Looks for something to do at the other workers, after a sleep. The caller has
/// to run it at once.
pub fn search(s: *Scheduler, summoned: bool) ?*Fiber {
    const rt = s.runtime;
    if (!summoned and s.hasReady()) return null;
    if (!rt.complete.load(.seq_cst)) return null;
    const n = rt.workers.len + 1;
    var round: usize = 0;
    // It may have been summoned because of an offer that was sent here.
    const found: ?*Fiber = pop(s) orelse found: while (true) : (round += 1) {
        var reserved = false;
        const start = s.randomWorker();
        for (0..n) |i| {
            const other = rt.schedulerAt((start + i) % n);
            if (other == s or other.offers.isEmpty()) continue;
            if (round < reserved_rounds and s.hasMoreThan(other)) {
                reserved = true;
                continue;
            }
            if (take(s, other)) |f| break :found f;
        }
        // The rest is for others to deal with if there is something to do here.
        if (s.hasReady() or s.mailbox.isPending()) break null;
        if (!reserved and (!summoned or round + 1 >= summoned_rounds)) break null;
        std.atomic.spinLoopHint();
    };
    if (summoned) _ = rt.searching.fetchSub(1, .seq_cst);
    // Workers that made offers during the search relied on it. This one sees them
    // before it sleeps, but may have other things to do first, also because of
    // messages that have not been looked at.
    if ((summoned or found != null) and exist(rt)) summon(s);
    return found;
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
