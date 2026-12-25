//! Cooperative scheduler: one thread, one ring, any number of fibers. A runtime
//! has one for each of its workers.
//!
//! There is no idle loop of its own. A fiber that has nothing to do runs the
//! event loop on its own stack until some fiber is ready, then switches to it.
//!
//! Invariants:
//! 1. Only the thread of the scheduler touches the ring, the ready queue and task
//!    records. Other threads post messages to the `Mailbox`.
//! 2. A fiber is in exactly one `State`, and in the ready queue at most once.
//! 3. A parked fiber checks its own condition in a loop. Wakes may be
//!    spurious; none is lost, because `wake` is called on this thread
//!    after the condition has become true.
//! 4. Memory and descriptors lent to the kernel stay valid until the
//!    completion of that very operation is reaped. An `Op` on a fiber's stack
//!    is safe because the fiber does not return before that.
//! 5. A cancel request releases nothing. It only makes an operation finish
//!    sooner.
//! 6. An operation that succeeds although it was canceled reports success, and
//!    the request stays pending.
//! 7. A cancel request is delivered once, until `recancel`, and never while
//!    the task is protected.
//! 8. Linked entries enter the kernel in one submit.
//! 9. The thread waits for events only when no fiber is ready, and submits
//!    first. The locks it may block on are held briefly, and never while
//!    waiting for anything.
//! 10. A stack is released only while running on another one.
//! 11. Every task that was spawned runs, even if it was canceled before.
//! 12. A fiber stays on its thread, and from the start of the task to its end,
//!    only this one accesses it. Exceptions are `Task.awaiter`, which is atomic,
//!    and what `runtime.groupLock` protects. Before the start, the task belongs to
//!    its creator, and after `publishEnd` to its awaiter.
const Scheduler = @This();

const std = @import("std");
const Io = std.Io;
const Alignment = std.mem.Alignment;
const assert = std.debug.assert;
const linux = std.os.linux;

const Context = @import("context.zig").Context;
const Runtime = @import("Runtime.zig");
const Mailbox = @import("Mailbox.zig");
const Offers = @import("Offers.zig");
const Ring = @import("Ring.zig");
const StackPool = @import("StackPool.zig");

runtime: *Runtime,
ring: Ring,
stacks: StackPool,
/// Tasks that are bound to this worker and have not ended. For `place`, so only
/// with several workers.
load: std.atomic.Value(usize) = .init(0),
/// For `randomWorker`.
random: u64,
main: Fiber,
current: *Fiber,
/// Runs the event loop when a task has ended and no other fiber is ready.
idle: Fiber,
idle_stack: StackPool.Stack,
mailbox: Mailbox = .{},
ready: Queue = .{},
/// Tasks that may start here or elsewhere. Only with several workers.
offers: Offers = .{},
/// A finished task whose stack is still in use. The next fiber to run deals
/// with it.
ended: ?*Task = null,
/// Switches since completions were last looked for.
switches: u32 = 0,

/// How many switches to make before looking for completions even though fibers
/// are ready.
const poll_interval = 61;

/// The scheduler running on this thread. Fibers never move between threads.
pub threadlocal var active: ?*Scheduler = null;

pub const Options = struct {
    stack_size: usize,
    cached_stacks: usize,
    ring_entries: u16,
};

/// The calling thread becomes that of the scheduler, and its stack the main
/// fiber.
pub fn init(s: *Scheduler, rt: *Runtime, options: Options) Ring.InitError!void {
    if (active != null) @panic("this thread has a runtime already");
    const idle_stack = StackPool.map(idle_stack_size) catch return error.SystemResources;
    errdefer StackPool.unmap(idle_stack);
    s.* = .{
        .runtime = rt,
        // Different for each worker
        .random = @intFromPtr(s) / @sizeOf(Scheduler),
        .ring = try .init(options.ring_entries),
        .stacks = .init(options.stack_size, options.cached_stacks),
        .main = .{ .home = s, .state = .running, .cancel = &s.main.own_cancel },
        .current = &s.main,
        .idle = .{
            .home = s,
            .context = .init(@ptrCast(@alignCast(idle_stack.ptr + idle_stack.len)), runIdle, s),
            .cancel = &s.idle.own_cancel,
        },
        .idle_stack = idle_stack,
    };
    s.stacks.spare = &rt.spare_stacks;
    active = s;
}

pub fn checkDeinit(s: *Scheduler) void {
    if (active != s) @panic("a runtime must be deinitialized on its own thread");
    if (s.current != &s.main) @panic("a runtime must not be deinitialized by one of its tasks");
}

/// All tasks must have ended.
pub fn deinit(s: *Scheduler) void {
    s.checkDeinit();
    s.mailbox.drain(s);
    s.mailbox.deinit(&s.ring);
    s.stacks.deinit();
    s.ring.deinit();
    StackPool.unmap(s.idle_stack);
    active = null;
    s.* = undefined;
}

/// Whether the caller runs on the thread of this scheduler, and so on a fiber.
pub fn isCurrent(s: *const Scheduler) bool {
    return active == s;
}

pub const Fiber = struct {
    /// Runs it from beginning to end. Changes only while it is `offered`.
    home: *Scheduler,
    context: Context = undefined,
    state: State = .parked,
    next: ?*Fiber = null,
    /// Of the task that the fiber was made for.
    own_cancel: Cancel = .{},
    /// Of the task that is running: `own_cancel`, or that of an `Inline`.
    cancel: *Cancel,
    /// What a cancel request has to interrupt. Nothing while protected.
    waiting: Waiting = .nothing,
    /// For `Futex`: where it waited last, and how often in a row.
    futex_address: usize = 0,
    futex_waits: u32 = 0,

    const State = enum { running, ready, parked, finished, offered };

    pub const Cancel = struct {
        requested: bool = false,
        /// `error.Canceled` was returned for the request.
        delivered: bool = false,
        protection: Io.CancelProtection = .unblocked,
        /// Of the task that is running this one inline.
        outer: ?*Cancel = null,

        pub fn isDue(c: *const Cancel) bool {
            return c.requested and !c.delivered and c.protection == .unblocked;
        }
    };

    pub const Waiting = union(enum) {
        nothing,
        op: *Ring.Op,
        /// Just wake the fiber up.
        wake,
        custom: *Interrupt,
    };

    pub const Interrupt = struct { call: *const fn (*Interrupt) void };

    pub fn shouldCancel(f: *const Fiber) bool {
        return f.cancel.isDue();
    }

    /// For others than the task itself. It can be out of date at once, but is
    /// always a worker that knows a later one if it is not the last.
    fn lastHome(f: *const Fiber) *Scheduler {
        return @atomicLoad(*Scheduler, &f.home, .acquire);
    }

    /// For `Offers`, with the lock of the previous home.
    pub fn moveTo(f: *Fiber, s: *Scheduler) void {
        @atomicStore(*Scheduler, &f.home, s, .release);
    }
};

pub const Queue = struct {
    head: ?*Fiber = null,
    tail: ?*Fiber = null,

    pub fn push(q: *Queue, f: *Fiber) void {
        f.next = null;
        if (q.tail) |tail| tail.next = f else q.head = f;
        q.tail = f;
    }

    pub fn append(q: *Queue, other: Queue) void {
        const head = other.head orelse return;
        if (q.tail) |tail| tail.next = head else q.head = head;
        q.tail = other.tail;
    }

    pub fn pop(q: *Queue) ?*Fiber {
        const f = q.head orelse return null;
        q.head = f.next;
        if (q.head == null) q.tail = null;
        f.next = null;
        return f;
    }
};

// Switching

/// Makes a parked fiber ready. Does nothing if it is not parked.
pub fn wake(s: *Scheduler, f: *Fiber) void {
    if (f.state != .parked) return;
    f.state = .ready;
    s.ready.push(f);
}

/// Suspends the current fiber until `wake`. The caller checks its condition
/// in a loop.
pub fn park(s: *Scheduler) void {
    const self = s.current;
    assert(self.state == .running);
    self.state = .parked;
    s.switchFrom(self);
}

/// Lets the fibers run that are ready already.
pub fn yield(s: *Scheduler) void {
    const self = s.current;
    assert(self.state == .running);
    self.state = .ready;
    s.ready.push(self);
    s.switchFrom(self);
}

fn switchFrom(s: *Scheduler, self: *Fiber) void {
    const next = s.nextReady();
    next.state = .running;
    if (next == self) return;
    s.current = next;
    self.context.switchTo(&next.context);
    s.afterSwitch();
}

fn afterSwitch(s: *Scheduler) void {
    const task = s.ended orelse return;
    s.ended = null;
    s.addLoad(-1);
    const group = task.group orelse return task.publishEnd();
    // Whoever waits for the group may go on to `Runtime.deinit`, so everything
    // but the stack, which stays here, has to be settled before.
    _ = s.addLive(-1);
    s.leaveGroup(task, group);
}

fn leaveGroup(s: *Scheduler, task: *Task, group: *Io.Group) void {
    const stack = task.stack;
    if (Group.remove(s, group, &task.member)) s.stacks.release(stack);
}

fn nextReady(s: *Scheduler) *Fiber {
    while (true) {
        if (s.switches >= poll_interval) {
            s.switches = 0;
            s.ring.poll(0);
        }
        s.mailbox.drain(s);
        if (s.popReady()) |f| {
            s.switches += 1;
            return f;
        }
        const summoned = s.mailbox.sleep(s);
        Offers.search(s, summoned);
    }
}

/// Alternates between tasks that run and those that have not started, so that
/// neither can keep the others from running.
fn popReady(s: *Scheduler) ?*Fiber {
    if (s.offers.isEmpty()) return s.ready.pop();
    if (s.switches % 2 == 0) return s.ready.pop() orelse Offers.pop(s);
    return Offers.pop(s) orelse s.ready.pop();
}

pub fn hasReady(s: *const Scheduler) bool {
    return s.ready.head != null;
}

const idle_stack_size = 256 * 1024;

fn runIdle(argument: *anyopaque) callconv(.c) noreturn {
    const s: *Scheduler = @ptrCast(@alignCast(argument));
    s.afterSwitch();
    while (true) s.switchFrom(&s.idle);
}

// Cancellation

/// Returns `error.Canceled` if a request is to be delivered now, and marks it
/// as delivered.
pub fn checkCancel(s: *Scheduler) Io.Cancelable!void {
    // A task that only computes calls nothing else. The request may come from
    // another thread, which waits for an answer.
    s.mailbox.drain(s);
    const self = s.current;
    if (!self.shouldCancel()) return;
    self.cancel.delivered = true;
    return error.Canceled;
}

pub fn recancel(s: *Scheduler) void {
    const self = s.current;
    assert(self.cancel.requested and self.cancel.delivered); // `error.Canceled` was not returned
    self.cancel.delivered = false;
}

/// Cancels the task that `f` was made for. The caller is the only one who can
/// release it. It may belong to another thread.
pub fn requestCancel(s: *Scheduler, f: *Fiber) void {
    if (s.cancelHere(f, &f.own_cancel, null) != .moved) return;
    const Request = struct {
        message: Mailbox.Message = .{ .run = receive },
        target: *Fiber,
        join: Join,

        fn receive(message: *Mailbox.Message, home: *Scheduler) void {
            const r: *@This() = @fieldParentPtr("message", message);
            if (home.cancelHere(r.target, &r.target.own_cancel, null) == .moved)
                return r.target.lastHome().mailbox.post(message);
            r.join.deliver();
        }
    };
    var request: Request = .{ .target = f, .join = .{ .fiber = s.current } };
    f.lastHome().mailbox.post(&request.message);
    request.join.wait(s);
}

/// Cancels one of the tasks that run on `f` if that belongs to this thread. Then
/// it sets `arrived`. A task that was only `offered` may be gone afterwards.
fn cancelHere(s: *Scheduler, f: *Fiber, target: *Fiber.Cancel, arrived: ?*bool) enum { moved, offered, started } {
    if (f.lastHome() != s) return .moved;
    if (s.runtime.isParallel()) {
        const blocking = s.runtime.blocking;
        s.offers.mutex.lockUncancelable(blocking);
        defer s.offers.mutex.unlock(blocking);
        // Somebody may have taken it before the lock.
        if (f.lastHome() != s) return .moved;
        if (arrived) |a| a.* = true;
        if (f.state == .offered) {
            target.requested = true;
            return .offered;
        }
    }
    s.requestCancelOf(f, target);
    return .started;
}

/// Cancels one of the tasks that run on `f`, and with it those it runs inline,
/// since it cannot go on before they end. A protected task does not pass the
/// request on: to its caller, `Io.async` is not a cancelation point.
fn requestCancelOf(s: *Scheduler, f: *Fiber, target: *Fiber.Cancel) void {
    const S = struct {
        /// Returns whether tasks run by that of `c` are concerned as well.
        fn mark(c: *Fiber.Cancel, t: *Fiber.Cancel) bool {
            if (c != t and !mark(c.outer.?, t)) return false;
            c.requested = true;
            return c.protection == .unblocked;
        }
    };
    _ = S.mark(f.cancel, target);
    if (!f.shouldCancel()) return;
    switch (f.waiting) {
        .nothing => {},
        .op => |op| s.ring.cancel(op),
        .wake => s.wake(f),
        .custom => |interrupt| interrupt.call(interrupt),
    }
}

// Kernel operations

pub const Interruptible = enum { cancelable, uncancelable };

/// Submits `sqe`, waits for its completion and returns the raw result.
///
/// Neither a cancel request nor the deadline is reported here: both end the
/// operation with `ECANCELED` or `EINTR`, unless it got a result first. The
/// caller asks `checkCancel` to tell them apart.
pub fn perform(
    s: *Scheduler,
    sqe: *const linux.io_uring_sqe,
    deadline: ?*const Ring.Deadline,
    interruptible: Interruptible,
) i32 {
    const self = s.current;
    var waiter: Waiter = .init(s);
    if (deadline) |d| {
        s.ring.submitWithDeadline(&waiter.op, sqe, d);
    } else {
        s.ring.reserve(1);
        s.ring.submit(&waiter.op, sqe);
    }
    // An uncancelable wait may be part of one that can be interrupted
    // otherwise.
    const outer = self.waiting;
    if (interruptible == .cancelable and self.cancel.protection == .unblocked)
        self.waiting = .{ .op = &waiter.op };
    waiter.wait();
    self.waiting = outer;
    return waiter.op.result;
}

/// An operation that wakes one fiber.
pub const Waiter = struct {
    op: Ring.Op,
    scheduler: *Scheduler,
    fiber: *Fiber,

    pub fn init(s: *Scheduler) Waiter {
        return .{ .op = .{ .notify = notify }, .scheduler = s, .fiber = s.current };
    }

    fn notify(op: *Ring.Op) void {
        const waiter: *Waiter = @fieldParentPtr("op", op);
        waiter.scheduler.wake(waiter.fiber);
    }

    pub fn wait(waiter: *Waiter) void {
        while (waiter.op.state != .done) waiter.scheduler.park();
    }
};

// Tasks

pub const Start = union(enum) {
    future: *const fn (context: *const anyopaque, result: *anyopaque) void,
    group: *const fn (context: *const anyopaque) void,
};

/// Lives at the top of its own stack, next to its arguments and result.
pub const Task = struct {
    fiber: Fiber,
    stack: StackPool.Stack,
    start: Start,
    context: [*]const u8,
    result: []u8,
    /// Who waits for this future, or `finished`.
    awaiter: std.atomic.Value(?*Join) = .init(null),
    /// Null for a future.
    group: ?*Io.Group = null,
    /// Only with a group.
    member: Group.Member = undefined,
    /// It was offered to another worker for having fewer tasks. See `Offers.pop`.
    sent: bool = false,
    /// Only for a task that is placed on another worker.
    start_message: Mailbox.Message = undefined,

    pub fn of(f: *Fiber) *Task {
        return @alignCast(@fieldParentPtr("fiber", f));
    }

    /// Binds it to its home, which is another worker, and makes it ready there.
    pub fn post(task: *Task) void {
        const home = task.fiber.home;
        home.addLoad(1);
        task.start_message = .{ .run = receiveStart };
        home.mailbox.post(&task.start_message);
    }

    fn receiveStart(message: *Mailbox.Message, s: *Scheduler) void {
        const task: *Task = @alignCast(@fieldParentPtr("start_message", message));
        s.wake(&task.fiber);
    }

    /// Marks a future whose stack is not in use anymore.
    const finished: *Join = @ptrFromInt(@alignOf(Join));

    /// The task may be gone right after the exchange.
    fn publishEnd(task: *Task) void {
        if (task.awaiter.swap(finished, .acq_rel)) |awaiter| awaiter.deliver();
    }
};

/// On the stack of a fiber that waits for the end of something. The fiber does
/// not go on before `done`, so whoever delivers it can still use it.
pub const Join = struct {
    fiber: *Fiber,
    /// For the thread of the fiber only.
    done: bool = false,
    message: Mailbox.Message = .{ .run = receive },

    pub fn wait(j: *Join, s: *Scheduler) void {
        while (!j.done) s.park();
    }

    /// From any thread. It must not be touched afterwards.
    pub fn deliver(j: *Join) void {
        const home = j.fiber.home;
        if (home.isCurrent()) receive(&j.message, home) else home.mailbox.post(&j.message);
    }

    fn receive(message: *Mailbox.Message, s: *Scheduler) void {
        const j: *Join = @fieldParentPtr("message", message);
        j.done = true;
        s.wake(j.fiber);
    }
};

pub fn addLoad(s: *Scheduler, n: isize) void {
    if (s.runtime.isParallel()) _ = s.load.fetchAdd(@bitCast(n), .monotonic);
}

/// Returns the new value.
fn addLive(s: *Scheduler, n: isize) usize {
    const live = &s.runtime.live;
    const operand: usize = @bitCast(n);
    if (s.runtime.isParallel()) return live.fetchAdd(operand, .acq_rel) +% operand;
    // Atomic operations are slow, so do without if there are no other threads.
    const new = live.load(.monotonic) +% operand;
    live.store(new, .monotonic);
    return new;
}

/// Where to put a new task. It can still move from there if it is `offered`.
pub fn firstHome(s: *Scheduler) *Scheduler {
    return if (s.runtime.placement == .scattered) s.place() else s;
}

/// The index of any worker. Taking turns would not do: if each task needs an even
/// number of them, half of the workers are never looked at.
pub fn randomWorker(s: *Scheduler) usize {
    s.random = s.random *% 0x5851f42d4c957f2d +% 0x14057b7ef767814f;
    return @intCast((s.random >> 32) * (s.runtime.workers.len + 1) >> 32);
}

/// Whether another worker should rather run the next task that waits.
pub fn hasMoreThan(s: *const Scheduler, other: *const Scheduler) bool {
    return other.load.load(.monotonic) + 1 < s.load.load(.monotonic);
}

/// Chooses the worker for a task that is about to start: this one, unless another
/// one has fewer tasks.
pub fn place(s: *Scheduler) *Scheduler {
    const rt = s.runtime;
    if (!rt.isParallel()) return s;
    const index = s.randomWorker();
    const other = rt.schedulerAt(index);
    switch (rt.placement) {
        .scattered => {
            if (other != s) return other;
            return rt.schedulerAt((index + 1) % (rt.workers.len + 1));
        },
        .balanced => {
            return if (s.hasMoreThan(other)) other else s;
        },
    }
}

/// Creates a task and makes it ready. Fails without side effects when there is
/// no room for it.
pub fn spawn(
    s: *Scheduler,
    start: Start,
    context: []const u8,
    context_alignment: Alignment,
    result_len: usize,
    result_alignment: Alignment,
) error{OutOfMemory}!*Task {
    const task = try s.create(s.firstHome(), start, context, context_alignment, result_len, result_alignment);
    s.launch(task);
    return task;
}

/// Makes a task that was created ready. Unless the caller has to await it, it
/// may be gone afterwards.
pub fn launch(s: *Scheduler, task: *Task) void {
    const home = task.fiber.home;
    if (home != s) return task.post();
    if (s.runtime.isParallel()) return Offers.offer(s, &task.fiber);
    s.wake(&task.fiber);
}

/// Like `launch`, but the task runs on this thread in any case.
pub fn launchHere(s: *Scheduler, task: *Task) void {
    assert(task.fiber.home == s);
    s.addLoad(1);
    s.wake(&task.fiber);
}

/// The caller has to `launch` it.
pub fn create(
    s: *Scheduler,
    home: *Scheduler,
    start: Start,
    context: []const u8,
    context_alignment: Alignment,
    result_len: usize,
    result_alignment: Alignment,
) error{OutOfMemory}!*Task {
    errdefer _ = s.addLive(-1);
    if (s.addLive(1) > s.runtime.max_tasks) return error.OutOfMemory;
    const stack = try s.stacks.acquire();
    errdefer s.stacks.release(stack);

    const top = @intFromPtr(stack.ptr) + stack.len;
    // Arguments and result may use a quarter of the stack.
    const limit = stack.len / 4;
    if (result_len > limit or context.len > limit) return error.OutOfMemory;
    const result_address = result_alignment.backward(top - result_len);
    const context_address = context_alignment.backward(result_address - context.len);
    const task_address = Alignment.of(Task).max(.@"16").backward(context_address - @sizeOf(Task));
    if (task_address < top - limit) return error.OutOfMemory;

    const context_copy: [*]u8 = @ptrFromInt(context_address);
    @memcpy(context_copy, context);
    const task: *Task = @ptrFromInt(task_address);
    task.* = .{
        .fiber = .{ .home = home, .context = .init(@ptrCast(@alignCast(task)), run, task), .cancel = &task.fiber.own_cancel },
        .stack = stack,
        .start = start,
        .context = context_copy,
        .result = @as([*]u8, @ptrFromInt(result_address))[0..result_len],
    };
    return task;
}

fn run(argument: *anyopaque) callconv(.c) noreturn {
    const task: *Task = @ptrCast(@alignCast(argument));
    const s = task.fiber.home;
    s.afterSwitch();
    switch (task.start) {
        .future => |start| start(task.context, task.result.ptr),
        .group => |start| start(task.context),
    }
    assert(task.fiber.waiting == .nothing and task.fiber.cancel == &task.fiber.own_cancel);
    task.fiber.state = .finished;
    // Others learn of the end when the stack is not in use anymore.
    s.ended = task;
    if (task.group == null) if (task.awaiter.load(.acquire)) |awaiter| if (awaiter.fiber.home == s) {
        // It cannot run before the switch, so save the detour through `idle`.
        s.ended = null;
        s.addLoad(-1);
        awaiter.deliver();
    };
    // Not `nextReady`: it may block, and nobody would learn of the end.
    const next = next: {
        if (s.switches < poll_interval) if (s.popReady()) |f| {
            s.switches += 1;
            f.state = .running;
            break :next f;
        };
        break :next &s.idle;
    };
    s.current = next;
    task.fiber.context.switchTo(&next.context);
    unreachable; // a finished fiber was resumed
}

/// Waits for a future and releases its task.
pub fn join(s: *Scheduler, task: *Task, result: []u8) void {
    var j: Join = .{ .fiber = s.current };
    if (task.awaiter.cmpxchgStrong(null, &j, .acq_rel, .acquire)) |other| {
        assert(other == Task.finished); // only one task may wait for a future
    } else j.wait(s);
    assert(result.len == task.result.len);
    @memcpy(result, task.result);
    s.stacks.release(task.stack);
    _ = s.addLive(-1);
}

/// Runs a task to completion on the current fiber, because there was no room
/// for one of its own. The task gets its own cancel state: it starts
/// unprotected, and an `error.Canceled` it swallows is still reported to the
/// caller at its next cancelation point.
pub const Inline = struct {
    cancel: Fiber.Cancel,
    group: ?*Io.Group,
    member: Group.Member,

    /// `scope` must not move until `end`.
    pub fn begin(scope: *Inline, s: *Scheduler, group: ?*Io.Group) void {
        const self = s.current;
        scope.* = .{
            .cancel = .{ .requested = self.shouldCancel(), .outer = self.cancel },
            .group = group,
            .member = .{ .fiber = self, .cancel = &scope.cancel },
        };
        self.cancel = &scope.cancel;
        // Others may cancel the group or wait for it meanwhile.
        if (group) |g| Group.add(s.runtime, g, &scope.member);
    }

    pub fn end(scope: *Inline, s: *Scheduler) void {
        if (scope.group) |g| {
            const removed = Group.remove(s, g, &scope.member);
            assert(removed); // this fiber started long ago
        }
        s.current.cancel = scope.cancel.outer.?;
    }
};

/// Implements `Io.Group`. The token points to the first member, so it is null
/// exactly when the group has no tasks.
pub const Group = struct {
    const State = packed struct(usize) {
        canceled: bool = false,
        _: u2 = 0,
        /// Address of the `Join` of the waiting fiber divided by 8.
        awaiter: @Int(.unsigned, @bitSizeOf(usize) - 3) = 0,
    };
    comptime {
        assert(@alignOf(Join) >= 8);
    }

    fn state(group: *Io.Group) *State {
        return @ptrCast(&group.state);
    }

    /// Lives as long as the task.
    pub const Member = struct {
        fiber: *Fiber,
        /// Tells the task from others on the same fiber.
        cancel: *Fiber.Cancel,
        previous: ?*Member = null,
        next: ?*Member = null,
        cancel_message: Mailbox.Message = .{ .run = receiveCancel },
        /// `cancel_message` was posted. Protected by the lock.
        posted: bool = false,
        /// It has arrived. For the thread of the fiber.
        arrived: bool = false,
        /// The task has ended before that.
        ended: bool = false,

        fn receiveCancel(message: *Mailbox.Message, s: *Scheduler) void {
            const member: *Member = @fieldParentPtr("cancel_message", message);
            switch (s.cancelHere(member.fiber, member.cancel, &member.arrived)) {
                .moved => member.fiber.lastHome().mailbox.post(message),
                .offered => {},
                .started => if (member.ended) {
                    const task: *Task = @alignCast(@fieldParentPtr("member", member));
                    s.leaveGroup(task, task.group.?);
                },
            }
        }
    };

    fn lock(rt: *Runtime, group: *Io.Group) void {
        if (rt.isParallel()) rt.groupLock(group).lockUncancelable(rt.blocking);
    }

    /// The group may be gone already.
    fn unlock(rt: *Runtime, group: *Io.Group) void {
        if (rt.isParallel()) rt.groupLock(group).unlock(rt.blocking);
    }

    fn first(group: *Io.Group) ?*Member {
        return @ptrCast(@alignCast(group.token.load(.monotonic)));
    }

    /// Before the task is launched.
    pub fn addTask(rt: *Runtime, group: *Io.Group, task: *Task) void {
        task.group = group;
        task.member = .{ .fiber = &task.fiber, .cancel = &task.fiber.own_cancel };
        add(rt, group, &task.member);
    }

    /// `member` is about to start.
    fn add(rt: *Runtime, group: *Io.Group, member: *Member) void {
        lock(rt, group);
        defer unlock(rt, group);
        member.next = first(group);
        if (member.next) |next| next.previous = member;
        group.token.store(member, .release);
        // Members that come after the cancel request are canceled too.
        if (state(group).canceled) member.cancel.requested = true;
    }

    /// On the thread of the member, which has ended. `member` may be released
    /// afterwards, unless this returns false. Then `receiveCancel` has to do it.
    fn remove(s: *Scheduler, group: *Io.Group, member: *Member) bool {
        const rt = s.runtime;
        lock(rt, group);
        if (member.posted and !member.arrived) {
            // The message is part of the member. It is in the mailbox of this
            // thread, or in that of one where the task was before it started.
            unlock(rt, group);
            s.mailbox.drain(s);
            if (!member.arrived) {
                assert(member.cancel == &member.fiber.own_cancel); // not inline
                member.ended = true;
                return false;
            }
            lock(rt, group);
        }
        if (member.next) |next| next.previous = member.previous;
        if (member.previous) |previous| {
            previous.next = member.next;
        } else if (member.next) |next| {
            group.token.store(next, .release);
        } else {
            const awaiter: ?*Join = @ptrFromInt(@as(usize, state(group).awaiter) << 3);
            group.state = 0;
            // The last access: `Io.Group.await` returns when it sees this.
            group.token.store(null, .release);
            unlock(rt, group);
            if (awaiter) |j| j.deliver();
            return true;
        }
        unlock(rt, group);
        return true;
    }

    fn cancelMembers(s: *Scheduler, group: *Io.Group) void {
        const rt = s.runtime;
        lock(rt, group);
        defer unlock(rt, group);
        // Without members there is nobody to reset the state.
        if (first(group) == null or state(group).canceled) return;
        state(group).canceled = true;
        var next = first(group);
        while (next) |member| : (next = member.next) {
            if (rt.isParallel()) {
                // Not a call, even if it is on this thread: it may cancel
                // another group, whose lock must not be taken now.
                member.posted = true;
                member.fiber.lastHome().mailbox.post(&member.cancel_message);
            } else s.requestCancelOf(member.fiber, member.cancel);
        }
    }

    const Interrupt = struct {
        interrupt: Fiber.Interrupt = .{ .call = call },
        scheduler: *Scheduler,
        group: *Io.Group,

        fn call(interrupt: *Fiber.Interrupt) void {
            const i: *Interrupt = @fieldParentPtr("interrupt", interrupt);
            cancelMembers(i.scheduler, i.group);
        }
    };

    fn wait(s: *Scheduler, group: *Io.Group) void {
        const rt = s.runtime;
        var j: Join = .{ .fiber = s.current };
        lock(rt, group);
        const empty = first(group) == null;
        if (!empty) {
            assert(state(group).awaiter == 0); // only one task may wait for a group
            state(group).awaiter = @intCast(@intFromPtr(&j) >> 3);
        }
        unlock(rt, group);
        // Not until the group is empty: whoever empties it still needs `j`.
        if (!empty) j.wait(s);
    }

    /// A cancel request for the caller is passed on to the members, and
    /// reported once they have all finished.
    pub fn await(s: *Scheduler, group: *Io.Group) Io.Cancelable!void {
        const self = s.current;
        var interrupt: Interrupt = .{ .scheduler = s, .group = group };
        if (self.shouldCancel()) cancelMembers(s, group);
        if (self.cancel.protection == .unblocked) self.waiting = .{ .custom = &interrupt.interrupt };
        wait(s, group);
        self.waiting = .nothing;
        return s.checkCancel();
    }

    pub fn cancel(s: *Scheduler, group: *Io.Group) void {
        cancelMembers(s, group);
        wait(s, group);
    }
};
