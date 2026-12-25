//! `Io.Batch` on the ring.
//!
//! Callers may drop a batch without canceling it in two cases, so no operation
//! may be left in the kernel then: after an error (`Io.operateTimeout` does
//! that) and after `awaitAsync`, which need not run operations concurrently
//! (an upstream test does that). Such operations are withdrawn from the kernel
//! and queued again, so waiting once more continues them. Only after a
//! successful `awaitConcurrent` do the others go on in the background.
//!
//! Other threads use `foreign_batch.zig`.
const std = @import("std");
const Io = std.Io;
const Storage = Io.Operation.Storage;
const Index = Io.Operation.OptionalIndex;
const assert = std.debug.assert;
const linux = std.os.linux;

const Mailbox = @import("Mailbox.zig");
const Ring = @import("Ring.zig");
const Runtime = @import("Runtime.zig");
const Scheduler = @import("Scheduler.zig");
const foreign_batch = @import("foreign_batch.zig");
const operations = @import("operations.zig");
const time = @import("time.zig");

/// Allocated while a batch has pending operations.
const State = struct {
    /// Runs the operations. While there are any, only its thread accesses the
    /// fields below.
    scheduler: *Scheduler,
    waiter: ?*Scheduler.Fiber = null,
    /// Of a task on another worker that waits for `in_flight` to become zero.
    remote_waiter: ?*Scheduler.Join = null,
    in_flight: usize = 0,
    /// Completions not looked at yet.
    done: ?*Entry = null,
    done_tail: ?*Entry = null,
    /// Indexed like `Io.Batch.storage`.
    entries: []Entry,

    fn get(rt: *Runtime, batch: *Io.Batch) error{OutOfMemory}!*State {
        if (find(batch)) |state| return state;
        const state = try rt.gpa.create(State);
        errdefer rt.gpa.destroy(state);
        state.* = .{
            .scheduler = rt.current(),
            .entries = try rt.gpa.alloc(Entry, batch.storage.len),
        };
        batch.userdata = state;
        return state;
    }

    /// Null if nothing is pending.
    fn find(batch: *const Io.Batch) ?*State {
        return @ptrCast(@alignCast(batch.userdata));
    }

    /// Frees the state if no operation needs it anymore.
    fn trim(rt: *Runtime, batch: *Io.Batch) void {
        const state = find(batch) orelse return;
        if (batch.pending.head != .none) return;
        assert(state.in_flight == 0 and state.done == null);
        rt.gpa.free(state.entries);
        rt.gpa.destroy(state);
        batch.userdata = null;
    }
};

const Entry = struct {
    op: Ring.Op,
    /// Used instead of `op` for what the ring cannot do.
    task: ?*Scheduler.Task,
    /// Of the task. Null if it was canceled.
    task_result: ?Io.Operation.Result,
    state: *State,
    next_done: ?*Entry,
    request: operations.Request,

    fn notify(op: *Ring.Op) void {
        const entry: *Entry = @fieldParentPtr("op", op);
        entry.finished();
    }

    fn finished(entry: *Entry) void {
        const state = entry.state;
        state.in_flight -= 1;
        entry.next_done = null;
        if (state.done_tail) |tail| tail.next_done = entry else state.done = entry;
        state.done_tail = entry;
        if (state.waiter) |fiber| state.scheduler.wake(fiber);
        if (state.in_flight == 0) if (state.remote_waiter) |j| {
            state.remote_waiter = null;
            j.deliver();
        };
    }

    fn submit(entry: *Entry, sqe: *const linux.io_uring_sqe) void {
        const ring = &entry.state.scheduler.ring;
        ring.reserve(1);
        entry.op = .{ .notify = notify };
        entry.state.in_flight += 1;
        ring.submit(&entry.op, sqe);
    }

    fn spawn(entry: *Entry) error{OutOfMemory}!void {
        const s = entry.state.scheduler;
        // `finished` must be called on this thread.
        const task = try s.create(
            s,
            .{ .future = runTask },
            std.mem.asBytes(&entry),
            .of(*Entry),
            0,
            .@"1",
        );
        entry.task = task;
        s.launchHere(task);
        entry.state.in_flight += 1;
    }

    fn runTask(context: *const anyopaque, _: *anyopaque) void {
        const entry: *Entry = @as(*const *Entry, @ptrCast(@alignCast(context))).*;
        const rt = entry.state.scheduler.runtime;
        entry.task_result = rt.io().operate(entry.request.operation) catch |err| switch (err) {
            error.Canceled => null,
        };
        entry.finished();
    }

    fn cancel(entry: *Entry) void {
        const s = entry.state.scheduler;
        if (entry.task) |task| s.requestCancel(&task.fiber) else s.ring.cancel(&entry.op);
    }

    /// Null if there is no result yet.
    fn takeResult(entry: *Entry) ?Io.Operation.Result {
        if (entry.task) |task| {
            entry.state.scheduler.runtime.current().join(task, &.{});
            return entry.task_result;
        }
        const raw = entry.op.result;
        return if (operations.isInterruption(raw)) null else entry.request.complete(raw);
    }
};

// List handling. The lists are chained through `batch.storage`.

pub fn popSubmitted(batch: *Io.Batch) ?u32 {
    if (batch.submitted.head == .none) return null;
    const index = batch.submitted.head.toIndex();
    batch.submitted.head = batch.storage[index].submission.node.next;
    if (batch.submitted.head == .none) batch.submitted.tail = .none;
    return index;
}

pub fn pushSubmitted(batch: *Io.Batch, index: u32, operation: Io.Operation) void {
    batch.storage[index] = .{ .submission = .{ .node = .{ .next = .none }, .operation = operation } };
    switch (batch.submitted.tail) {
        .none => batch.submitted.head = .fromIndex(index),
        else => |tail| batch.storage[tail.toIndex()].submission.node.next = .fromIndex(index),
    }
    batch.submitted.tail = .fromIndex(index);
}

fn pushPending(batch: *Io.Batch, index: u32, tag: Io.Operation.Tag) void {
    const tail = batch.pending.tail;
    batch.storage[index] = .{ .pending = .{
        .node = .{ .prev = tail, .next = .none },
        .tag = tag,
        .userdata = undefined,
    } };
    switch (tail) {
        .none => batch.pending.head = .fromIndex(index),
        else => batch.storage[tail.toIndex()].pending.node.next = .fromIndex(index),
    }
    batch.pending.tail = .fromIndex(index);
}

fn removePending(batch: *Io.Batch, index: u32) void {
    const node = batch.storage[index].pending.node;
    switch (node.prev) {
        .none => batch.pending.head = node.next,
        else => |prev| batch.storage[prev.toIndex()].pending.node.next = node.next,
    }
    switch (node.next) {
        .none => batch.pending.tail = node.prev,
        else => |next| batch.storage[next.toIndex()].pending.node.prev = node.prev,
    }
}

pub fn pushCompleted(batch: *Io.Batch, index: u32, result: Io.Operation.Result) void {
    batch.storage[index] = .{ .completion = .{ .node = .{ .next = .none }, .result = result } };
    switch (batch.completed.tail) {
        .none => batch.completed.head = .fromIndex(index),
        else => |tail| batch.storage[tail.toIndex()].completion.node.next = .fromIndex(index),
    }
    batch.completed.tail = .fromIndex(index);
}

fn pushUnused(batch: *Io.Batch, index: u32) void {
    const tail = batch.unused.tail;
    batch.storage[index] = .{ .unused = .{ .prev = tail, .next = .none } };
    switch (tail) {
        .none => batch.unused.head = .fromIndex(index),
        else => batch.storage[tail.toIndex()].unused.next = .fromIndex(index),
    }
    batch.unused.tail = .fromIndex(index);
}

/// Hands every submitted operation to the kernel, or none if it fails.
fn start(rt: *Runtime, batch: *Io.Batch) error{OutOfMemory}!void {
    if (batch.submitted.head == .none) return;
    const state = try State.get(rt, batch);
    while (popSubmitted(batch)) |index| {
        const operation = batch.storage[index].submission.operation;
        const entry = &state.entries[index];
        entry.state = state;
        entry.task = null;
        entry.request.init(operation);
        if (operation == .device_io_control) {
            entry.spawn() catch |err| {
                pushSubmitted(batch, index, operation);
                withdraw(rt.current(), batch, .requeue);
                State.trim(rt, batch);
                return err;
            };
            pushPending(batch, index, operation);
            continue;
        }
        var sqe: linux.io_uring_sqe = undefined;
        switch (entry.request.prepare(&sqe)) {
            .result => |result| pushCompleted(batch, index, result),
            .submit => {
                pushPending(batch, index, operation);
                entry.submit(&sqe);
            },
        }
    }
}

/// What to do with operations that ended without a result.
const Withdrawn = enum { resubmit, requeue, drop };

/// Moves finished operations to where they belong.
fn collect(batch: *Io.Batch, withdrawn: Withdrawn) void {
    const state = State.find(batch) orelse return;
    while (state.done) |entry| {
        state.done = entry.next_done;
        if (state.done == null) state.done_tail = null;
        const index: u32 = @intCast(entry - state.entries.ptr);
        const request = &entry.request;
        var result = entry.takeResult();
        if (result == null) switch (withdrawn) {
            .resubmit => {
                var sqe: linux.io_uring_sqe = undefined;
                switch (request.prepare(&sqe)) {
                    .submit => {
                        entry.submit(&sqe);
                        continue;
                    },
                    .result => |r| result = r,
                }
            },
            .requeue, .drop => result = request.partial(),
        };
        removePending(batch, index);
        if (result) |r| {
            pushCompleted(batch, index, r);
        } else switch (withdrawn) {
            .resubmit => unreachable,
            .requeue => pushSubmitted(batch, index, request.operation),
            .drop => pushUnused(batch, index),
        }
    }
}

fn cancelPending(state: *State, batch: *Io.Batch) void {
    var index = batch.pending.head;
    while (index != .none) : (index = batch.storage[index.toIndex()].pending.node.next)
        state.entries[index.toIndex()].cancel();
}

/// Takes back the operations of another worker. It needs no memory, so that
/// `cancel` cannot fail.
const Remote = struct {
    message: Mailbox.Message = .{ .run = receive },
    batch: *Io.Batch,
    join: Scheduler.Join,

    fn receive(message: *Mailbox.Message, _: *Scheduler) void {
        const r: *Remote = @fieldParentPtr("message", message);
        const state = State.find(r.batch).?;
        cancelPending(state, r.batch);
        if (state.in_flight == 0) r.join.deliver() else state.remote_waiter = &r.join;
    }
};

/// A batch may be passed on to a task on another worker. Its operations move
/// along.
fn adopt(rt: *Runtime, batch: *Io.Batch) void {
    if (!isElsewhere(rt, batch)) return;
    withdraw(rt.current(), batch, .requeue);
    State.trim(rt, batch);
}

fn isElsewhere(rt: *Runtime, batch: *Io.Batch) bool {
    const state = State.find(batch) orelse return false;
    return state.scheduler != rt.current();
}

/// Takes every pending operation back from the kernel.
fn withdraw(s: *Scheduler, batch: *Io.Batch, withdrawn: Withdrawn) void {
    const state = State.find(batch) orelse return;
    if (state.scheduler == s) {
        cancelPending(state, batch);
        state.waiter = s.current;
        while (state.in_flight != 0) s.park();
        state.waiter = null;
    } else {
        var request: Remote = .{ .batch = batch, .join = .{ .fiber = s.current } };
        state.scheduler.mailbox.post(&request.message);
        request.join.wait(s);
    }
    collect(batch, withdrawn);
    assert(batch.pending.head == .none);
}

fn wait(rt: *Runtime, batch: *Io.Batch, timeout: Io.Timeout) (Io.Cancelable || Io.Timeout.Error)!void {
    const s = rt.current();
    const self = s.current;
    defer State.trim(rt, batch);
    collect(batch, .resubmit);
    if (batch.completed.head != .none or batch.pending.head == .none) return;
    const state = State.find(batch).?;

    const deadline = time.deadlineFrom(rt, timeout);
    var timer: Scheduler.Waiter = .init(s);
    if (deadline) |*d| {
        var sqe: linux.io_uring_sqe = undefined;
        sqe.prep_timeout(&d.timespec, 0, d.flags);
        s.ring.reserve(1);
        s.ring.submit(&timer.op, &sqe);
    }
    defer if (deadline != null) {
        s.ring.cancel(&timer.op);
        timer.wait();
    };

    while (true) {
        // Any use of the ring may have reaped completions.
        collect(batch, .resubmit);
        if (batch.completed.head != .none) return;
        assert(batch.pending.head != .none);
        const canceled = self.shouldCancel();
        if (canceled or timer.op.state == .done) {
            withdraw(s, batch, .requeue);
            // Results are not to be lost, so they go first.
            if (batch.completed.head != .none) return;
            if (canceled) try s.checkCancel();
            return error.Timeout;
        }
        if (self.cancel.protection == .unblocked) self.waiting = .wake;
        state.waiter = self;
        s.park();
        state.waiter = null;
        self.waiting = .nothing;
    }
}

const wrong_thread = "a batch with pending operations can only be used on the threads of its runtime";

/// Like `Scheduler.checkCancel`, but pending operations are withdrawn before an
/// error is returned. If one of them turns out to be complete, its result goes
/// first, and this returns true.
fn checkCancel(rt: *Runtime, batch: *Io.Batch) Io.Cancelable!bool {
    if (!rt.current().current.shouldCancel()) return false;
    withdraw(rt.current(), batch, .requeue);
    State.trim(rt, batch);
    if (batch.completed.head != .none) return true;
    try rt.current().checkCancel();
    unreachable;
}

// Slots

pub fn awaitAsync(userdata: ?*anyopaque, batch: *Io.Batch) Io.Cancelable!void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) {
        if (batch.userdata != null) @panic(wrong_thread);
        return foreign_batch.wait(rt, batch, .none) catch |err| switch (err) {
            error.Timeout => unreachable,
            error.Canceled => |e| return e,
            error.ConcurrencyUnavailable => operateFirst(rt, batch),
        };
    }
    if (try checkCancel(rt, batch)) return;
    adopt(rt, batch);
    // Allowed to run operations one by one, so do that with the first.
    start(rt, batch) catch return operateFirst(rt, batch);
    wait(rt, batch, .none) catch |err| switch (err) {
        error.Timeout => unreachable,
        error.Canceled => |e| return e,
    };
    withdraw(rt.current(), batch, .requeue);
    State.trim(rt, batch);
}

pub fn awaitConcurrent(
    userdata: ?*anyopaque,
    batch: *Io.Batch,
    timeout: Io.Timeout,
) Io.Batch.AwaitConcurrentError!void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) {
        if (batch.userdata != null) @panic(wrong_thread);
        return foreign_batch.wait(rt, batch, timeout);
    }
    if (try checkCancel(rt, batch)) return;
    // Taking it over can last a while, and that counts.
    const limit = if (isElsewhere(rt, batch)) timeout.toDeadline(rt.io()) else timeout;
    adopt(rt, batch);
    start(rt, batch) catch return error.ConcurrencyUnavailable;
    return wait(rt, batch, limit);
}

pub fn cancel(userdata: ?*anyopaque, batch: *Io.Batch) void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) {
        if (batch.userdata != null) @panic(wrong_thread);
        return;
    }
    withdraw(rt.current(), batch, .drop);
    State.trim(rt, batch);
}

fn operateFirst(rt: *Runtime, batch: *Io.Batch) Io.Cancelable!void {
    if (batch.completed.head != .none) return;
    const index = popSubmitted(batch).?;
    const operation = batch.storage[index].submission.operation;
    const result = rt.io().operate(operation) catch |err| {
        pushSubmitted(batch, index, operation);
        return err;
    };
    pushCompleted(batch, index, result);
}
