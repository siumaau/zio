//! Slots for futures, groups and cancelation.
//!
//! Tasks belong to the workers. On other threads `async` runs its function at
//! once and `concurrent` reports that it cannot, both of which the interface
//! allows. Waiting for a task there is a bug in the caller and panics.
const std = @import("std");
const Io = std.Io;
const Alignment = std.mem.Alignment;

const Runtime = @import("Runtime.zig");
const Scheduler = @import("Scheduler.zig");
const Group = Scheduler.Group;
const Task = Scheduler.Task;

pub fn async(
    userdata: ?*anyopaque,
    result: []u8,
    result_alignment: Alignment,
    context: []const u8,
    context_alignment: Alignment,
    start: *const fn (context: *const anyopaque, result: *anyopaque) void,
) ?*Io.AnyFuture {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) {
        start(context.ptr, result.ptr);
        return null;
    }
    const s = rt.current();
    const task = s.spawn(
        .{ .future = start },
        context,
        context_alignment,
        result.len,
        result_alignment,
    ) catch {
        var scope: Scheduler.Inline = undefined;
        scope.begin(s, null);
        defer scope.end(s);
        start(context.ptr, result.ptr);
        return null;
    };
    return @ptrCast(task);
}

pub fn concurrent(
    userdata: ?*anyopaque,
    result_len: usize,
    result_alignment: Alignment,
    context: []const u8,
    context_alignment: Alignment,
    start: *const fn (context: *const anyopaque, result: *anyopaque) void,
) Io.ConcurrentError!*Io.AnyFuture {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return error.ConcurrencyUnavailable;
    const task = rt.current().spawn(
        .{ .future = start },
        context,
        context_alignment,
        result_len,
        result_alignment,
    ) catch return error.ConcurrencyUnavailable;
    return @ptrCast(task);
}

fn requireOwner(rt: *Runtime) *Scheduler {
    if (!rt.isOwner()) @panic("a task can be awaited or canceled only on the threads of its runtime");
    return rt.current();
}

pub fn await(userdata: ?*anyopaque, future: *Io.AnyFuture, result: []u8, _: Alignment) void {
    const s = requireOwner(.from(userdata));
    s.join(@ptrCast(@alignCast(future)), result);
}

pub fn cancel(userdata: ?*anyopaque, future: *Io.AnyFuture, result: []u8, _: Alignment) void {
    const s = requireOwner(.from(userdata));
    const task: *Task = @ptrCast(@alignCast(future));
    s.requestCancel(&task.fiber);
    s.join(task, result);
}

pub fn groupAsync(
    userdata: ?*anyopaque,
    group: *Io.Group,
    context: []const u8,
    context_alignment: Alignment,
    start: *const fn (context: *const anyopaque) void,
) void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) {
        // Only workers put members into groups. They could be
        // canceled or awaited without regard to this one.
        if (group.token.load(.acquire) != null) @panic("a group with tasks was used on another thread");
        return start(context.ptr);
    }
    groupConcurrent(userdata, group, context, context_alignment, start) catch {
        const s = rt.current();
        var scope: Scheduler.Inline = undefined;
        scope.begin(s, group);
        defer scope.end(s);
        start(context.ptr);
    };
}

pub fn groupConcurrent(
    userdata: ?*anyopaque,
    group: *Io.Group,
    context: []const u8,
    context_alignment: Alignment,
    start: *const fn (context: *const anyopaque) void,
) Io.ConcurrentError!void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return error.ConcurrencyUnavailable;
    const s = rt.current();
    const task = s.create(s.firstHome(), .{ .group = start }, context, context_alignment, 0, .@"1") catch
        return error.ConcurrencyUnavailable;
    Group.addTask(rt, group, task);
    s.launch(task);
}

pub fn groupAwait(userdata: ?*anyopaque, group: *Io.Group, _: *anyopaque) Io.Cancelable!void {
    return Group.await(requireOwner(.from(userdata)), group);
}

pub fn groupCancel(userdata: ?*anyopaque, group: *Io.Group, _: *anyopaque) void {
    return Group.cancel(requireOwner(.from(userdata)), group);
}

pub fn recancel(userdata: ?*anyopaque) void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.recancel(rt.blocking.userdata);
    rt.current().recancel();
}

pub fn swapCancelProtection(userdata: ?*anyopaque, new: Io.CancelProtection) Io.CancelProtection {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.swapCancelProtection(rt.blocking.userdata, new);
    const protection = &rt.current().current.cancel.protection;
    defer protection.* = new;
    return protection.*;
}

pub fn checkCancel(userdata: ?*anyopaque) Io.Cancelable!void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.checkCancel(rt.blocking.userdata);
    return rt.current().checkCancel();
}

/// Called while a panic is being handled: nothing may be canceled from now on.
pub fn crashHandler(userdata: ?*anyopaque) void {
    const rt: *Runtime = .from(userdata);
    if (!rt.isOwner()) return rt.blocking.vtable.crashHandler(rt.blocking.userdata);
    rt.current().current.cancel.protection = .blocked;
}
