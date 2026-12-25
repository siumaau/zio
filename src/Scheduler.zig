//! Cooperative scheduler: one thread, one ring, any number of fibers.
//!
//! There is no idle loop of its own. A fiber that has nothing to do runs the
//! event loop on its own stack until some fiber is ready, then switches to it.
//!
//! Invariants:
//! 1. Only the owner thread touches the ring, the ready queue and task
//!    records. Other threads interact through futexes only.
//! 2. A fiber is in exactly one `State`, and in the ready queue at most once.
//! 3. A parked fiber checks its own condition in a loop. Wakes may be
//!    spurious; none is lost, because whoever makes the condition true runs
//!    on the owner thread and calls `wake` afterwards.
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
//! 9. The thread blocks only when no fiber is ready, and submits first.
//! 10. A stack is released only while running on another one.
//! 11. Every task that was spawned runs, even if it was canceled before.
const Scheduler = @This();

const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const Alignment = std.mem.Alignment;
const assert = std.debug.assert;
const linux = std.os.linux;

const Ring = @import("Ring.zig");
const StackPool = @import("StackPool.zig");

ring: Ring,
stacks: StackPool,
max_tasks: usize,
main: Fiber,
current: *Fiber,
ready: Queue = .{},
/// A finished group task whose stack is still in use. Released by the next
/// fiber to run.
dead: ?*Task = null,
/// Switches since completions were last looked for.
switches: u32 = 0,

/// How many switches to make before looking for completions even though fibers
/// are ready.
const poll_interval = 61;

/// The scheduler running on this thread. Fibers never move between threads.
threadlocal var active: ?*Scheduler = null;

pub const Options = struct {
    stack_size: usize,
    cached_stacks: usize,
    max_tasks: usize,
    ring_entries: u16,
};

/// The calling thread becomes the owner, and its stack the main fiber.
pub fn init(s: *Scheduler, options: Options) Ring.InitError!void {
    if (active != null) @panic("this thread has a runtime already");
    s.* = .{
        .ring = try .init(options.ring_entries),
        .stacks = .init(options.stack_size, options.cached_stacks),
        .max_tasks = options.max_tasks,
        .main = .{ .state = .running, .cancel = &s.main.own_cancel },
        .current = &s.main,
    };
    active = s;
}

pub fn deinit(s: *Scheduler) void {
    if (active != s) @panic("a runtime must be deinitialized on its own thread");
    if (s.current != &s.main) @panic("a runtime must not be deinitialized by one of its tasks");
    if (s.stacks.live != 0) @panic("tasks were neither awaited nor canceled");
    s.stacks.deinit();
    s.ring.deinit();
    active = null;
    s.* = undefined;
}

/// Whether the caller runs on the owner thread, and so on a fiber.
pub fn isOwner(s: *const Scheduler) bool {
    return active == s;
}

pub const Fiber = struct {
    context: Io.fiber.Context = undefined,
    state: State = .parked,
    next: ?*Fiber = null,
    /// Of the task that the fiber was made for.
    own_cancel: Cancel = .{},
    /// Of the task that is running: `own_cancel`, or that of an `Inline`.
    cancel: *Cancel,
    /// What a cancel request has to interrupt. Nothing while protected.
    waiting: Waiting = .nothing,

    const State = enum { running, ready, parked, finished };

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
};

const Queue = struct {
    head: ?*Fiber = null,
    tail: ?*Fiber = null,

    fn push(q: *Queue, f: *Fiber) void {
        f.next = null;
        if (q.tail) |tail| tail.next = f else q.head = f;
        q.tail = f;
    }

    fn pop(q: *Queue) ?*Fiber {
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

fn switchFrom(s: *Scheduler, self: *Fiber) void {
    const next = s.nextReady();
    next.state = .running;
    if (next == self) return;
    s.current = next;
    contextSwitch(&self.context, &next.context);
    s.afterSwitch();
}

inline fn contextSwitch(old: *Io.fiber.Context, new: *Io.fiber.Context) void {
    // `Io.fiber.contextSwitch` of Zig 0.17.1 does not tell the compiler that
    // x18 changes, which is an ordinary register on Linux. Callers of a
    // function do not expect it to be preserved.
    const mode: std.lang.CallModifier = if (builtin.cpu.arch == .aarch64) .never_inline else .always_inline;
    @call(mode, switchTo, .{ old, new });
}

fn switchTo(old: *Io.fiber.Context, new: *Io.fiber.Context) void {
    _ = Io.fiber.contextSwitch(&.{ .old = old, .new = new });
}

fn afterSwitch(s: *Scheduler) void {
    if (s.dead) |task| {
        s.dead = null;
        s.stacks.release(task.stack);
    }
}

fn nextReady(s: *Scheduler) *Fiber {
    while (true) {
        if (s.switches >= poll_interval) {
            s.switches = 0;
            s.ring.poll(0);
        }
        if (s.ready.pop()) |f| {
            s.switches += 1;
            return f;
        }
        s.switches = 0;
        s.ring.poll(1);
    }
}

// Cancellation

/// Returns `error.Canceled` if a request is to be delivered now, and marks it
/// as delivered.
pub fn checkCancel(s: *Scheduler) Io.Cancelable!void {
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

/// Cancels the task that `f` was made for.
pub fn requestCancel(s: *Scheduler, f: *Fiber) void {
    s.requestCancelOf(f, &f.own_cancel);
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
    scheduler: *Scheduler,
    stack: StackPool.Stack,
    start: Start,
    context: [*]const u8,
    result: []u8,
    /// Who waits for this future.
    awaiter: ?*Fiber = null,
    /// Null for a future.
    group: ?*Io.Group = null,
    member: Group.Member,
};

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
    if (s.stacks.live >= s.max_tasks) return error.OutOfMemory;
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
        .fiber = .{ .context = initialContext(task), .cancel = &task.fiber.own_cancel },
        .member = .{ .fiber = &task.fiber, .cancel = &task.fiber.own_cancel },
        .scheduler = s,
        .stack = stack,
        .start = start,
        .context = context_copy,
        .result = @as([*]u8, @ptrFromInt(result_address))[0..result_len],
    };
    s.wake(&task.fiber);
    return task;
}

fn initialContext(task: *Task) Io.fiber.Context {
    // The frame pointer carries the argument of `entry`.
    const frame = @intFromPtr(task);
    return switch (builtin.cpu.arch) {
        .x86_64 => context: {
            // As if called: the stack is misaligned by the return address,
            // which is null to end stack traces.
            const sp = frame - 8;
            @as(*usize, @ptrFromInt(sp)).* = 0;
            break :context .{ .rsp = sp, .rbp = frame, .rip = @intFromPtr(&entry) };
        },
        .aarch64 => .{ .sp = frame, .fp = frame, .pc = @intFromPtr(&entry) },
        else => |arch| @compileError("unsupported architecture: " ++ @tagName(arch)),
    };
}

fn entry() callconv(.naked) void {
    switch (builtin.cpu.arch) {
        .x86_64 => asm volatile (
            \\ movq %%rbp, %%rdi
            \\ xorl %%ebp, %%ebp
            \\ jmp %[run:P]
            :
            : [run] "X" (&run),
        ),
        .aarch64 => asm volatile (
            \\ mov x0, fp
            \\ mov fp, #0
            \\ mov lr, #0
            \\ b %[run]
            :
            : [run] "X" (&run),
        ),
        else => |arch| @compileError("unsupported architecture: " ++ @tagName(arch)),
    }
}

fn run(task: *Task) callconv(.c) noreturn {
    const s = task.scheduler;
    s.afterSwitch();
    switch (task.start) {
        .future => |start| start(task.context, task.result.ptr),
        .group => |start| start(task.context),
    }
    assert(task.fiber.waiting == .nothing and task.fiber.cancel == &task.fiber.own_cancel);
    task.fiber.state = .finished;
    if (task.group) |group| {
        Group.remove(s, group, &task.member);
        // Nobody else refers to a group task.
        s.switchAwayForever(task, .release);
    } else {
        // The awaiter releases the stack. It cannot run before the switch.
        if (task.awaiter) |awaiter| s.wake(awaiter);
        s.switchAwayForever(task, .keep);
    }
}

fn switchAwayForever(s: *Scheduler, task: *Task, stack: enum { release, keep }) noreturn {
    const next = s.nextReady();
    next.state = .running;
    s.current = next;
    // Set only now: looking for a ready fiber runs on this stack.
    if (stack == .release) s.dead = task;
    contextSwitch(&task.fiber.context, &next.context);
    unreachable; // a finished fiber was resumed
}

/// Waits for a future and releases its task.
pub fn join(s: *Scheduler, task: *Task, result: []u8) void {
    assert(task.scheduler == s and task.awaiter == null);
    task.awaiter = s.current;
    while (task.fiber.state != .finished) s.park();
    assert(result.len == task.result.len);
    @memcpy(result, task.result);
    s.stacks.release(task.stack);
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
        if (group) |g| Group.add(g, &scope.member);
    }

    pub fn end(scope: *Inline, s: *Scheduler) void {
        if (scope.group) |g| Group.remove(s, g, &scope.member);
        s.current.cancel = scope.cancel.outer.?;
    }
};

/// Implements `Io.Group`. The token points to the first member, so it is null
/// exactly when the group has no tasks.
pub const Group = struct {
    const State = packed struct(usize) {
        canceled: bool = false,
        _: u2 = 0,
        /// Address of the waiting fiber divided by 8.
        awaiter: @Int(.unsigned, @bitSizeOf(usize) - 3) = 0,
    };
    comptime {
        assert(@alignOf(Fiber) >= 8);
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
    };

    fn first(group: *Io.Group) ?*Member {
        return @ptrCast(@alignCast(group.token.load(.monotonic)));
    }

    /// `member` is about to start.
    pub fn add(group: *Io.Group, member: *Member) void {
        member.next = first(group);
        if (member.next) |next| next.previous = member;
        group.token.store(member, .release);
        // Members that come after the cancel request are canceled too.
        if (state(group).canceled) member.cancel.requested = true;
    }

    fn remove(s: *Scheduler, group: *Io.Group, member: *Member) void {
        if (member.next) |next| next.previous = member.previous;
        if (member.previous) |previous| {
            previous.next = member.next;
            return;
        }
        group.token.store(member.next, .release);
        if (member.next != null) return;
        const awaiter: ?*Fiber = @ptrFromInt(@as(usize, state(group).awaiter) << 3);
        if (awaiter) |f| s.wake(f);
    }

    fn cancelMembers(s: *Scheduler, group: *Io.Group) void {
        if (state(group).canceled) return;
        state(group).canceled = true;
        var next = first(group);
        while (next) |member| : (next = member.next) s.requestCancelOf(member.fiber, member.cancel);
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
        assert(state(group).awaiter == 0); // only one task may wait for a group
        state(group).awaiter = @intCast(@intFromPtr(s.current) >> 3);
        while (first(group) != null) s.park();
        group.state = 0;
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
