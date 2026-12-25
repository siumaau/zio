//! Slots implemented by `Io.Threaded`, either on one of its threads while the
//! calling fiber is parked, or directly when the call cannot block for long.
const std = @import("std");
const Io = std.Io;
const assert = std.debug.assert;

const Runtime = @import("Runtime.zig");
const Futex = @import("Futex.zig");
const Scheduler = @import("Scheduler.zig");
const time = @import("time.zig");

pub const Mode = enum { direct, offloaded };

/// How long a call waits for one of the `offload_limit` threads before it adds
/// a thread of its own. Blocked calls may depend on later ones to finish, so
/// the limit must not be a hard one.
const patience: Io.Timeout = .{ .duration = .{ .raw = .fromMilliseconds(10), .clock = .awake } };

/// Returns an implementation of the slot `name` that has the exact type of the
/// slot.
pub fn slot(comptime name: []const u8, comptime mode: Mode) @FieldType(Io.VTable, name) {
    const info = @typeInfo(@typeInfo(@FieldType(Io.VTable, name)).pointer.child).@"fn";
    const R = info.return_type.?;
    const P = info.param_types;
    const call = Slot(name, mode, R).call;
    return switch (P.len) {
        1 => &struct {
            fn f(u: ?*anyopaque) R {
                return call(u, .{});
            }
        }.f,
        2 => &struct {
            fn f(u: ?*anyopaque, a: P[1].?) R {
                return call(u, .{a});
            }
        }.f,
        3 => &struct {
            fn f(u: ?*anyopaque, a: P[1].?, b: P[2].?) R {
                return call(u, .{ a, b });
            }
        }.f,
        4 => &struct {
            fn f(u: ?*anyopaque, a: P[1].?, b: P[2].?, c: P[3].?) R {
                return call(u, .{ a, b, c });
            }
        }.f,
        5 => &struct {
            fn f(u: ?*anyopaque, a: P[1].?, b: P[2].?, c: P[3].?, d: P[4].?) R {
                return call(u, .{ a, b, c, d });
            }
        }.f,
        6 => &struct {
            fn f(u: ?*anyopaque, a: P[1].?, b: P[2].?, c: P[3].?, d: P[4].?, e: P[5].?) R {
                return call(u, .{ a, b, c, d, e });
            }
        }.f,
        else => @compileError("add a case for this number of parameters"),
    };
}

fn Slot(comptime name: []const u8, comptime mode: Mode, comptime R: type) type {
    return struct {
        fn call(userdata: ?*anyopaque, args: anytype) R {
            const rt: *Runtime = .from(userdata);
            const function = @field(rt.blocking.vtable, name);
            const all_args = .{rt.blocking.userdata} ++ args;
            if (!rt.isOwner()) return @call(.auto, function, all_args);
            if (comptime canBeCanceled(R)) try rt.scheduler.checkCancel();
            return switch (mode) {
                .direct => @call(.auto, function, all_args),
                .offloaded => run(rt, R, function, all_args),
            };
        }
    };
}

fn canBeCanceled(comptime R: type) bool {
    return hasError(R, "Canceled");
}

fn hasError(comptime R: type, comptime wanted: []const u8) bool {
    const E = switch (@typeInfo(R)) {
        .error_union => |u| u.error_set,
        .error_set => R,
        else => return false,
    };
    for (@typeInfo(E).error_set.error_names.?) |name| {
        if (std.mem.eql(u8, name, wanted)) return true;
    }
    return false;
}

/// Calls `function` on another thread and parks until it returns.
///
/// A cancel request interrupts the system call the function is blocked in, if
/// it can be interrupted. In any case this waits for the function to return,
/// because it uses memory of the caller.
///
/// Without a thread to be had, it returns `error.SystemResources` if the
/// function has this error. The others are run on the spot: they cannot report
/// it, and do not wait for anything that needs another task.
pub fn run(rt: *Runtime, comptime R: type, function: anytype, args: anytype) R {
    return tryRun(rt, R, function, args) catch {
        if (comptime hasError(R, "SystemResources")) return error.SystemResources;
        return @call(.auto, function, args);
    };
}

/// Fails without calling `function`.
pub fn tryRun(rt: *Runtime, comptime R: type, function: anytype, args: anytype) error{NoThread}!R {
    const s = &rt.scheduler;
    const Job = struct {
        call: Call,
        function: @TypeOf(function),
        args: @TypeOf(args),
        result: R,

        fn work(job: *@This()) void {
            job.result = @call(.auto, job.function, job.args);
            // `job` may be gone right after the store. The address is only
            // used as a key by the wake, and a stray wake is harmless.
            const done = &job.call.done;
            @atomicStore(u32, done, 1, .release);
            _ = Futex.wakeKernel(done, 1);
        }
    };
    var job: Job = .{
        .call = .{ .rt = rt },
        .function = function,
        .args = args,
        .result = undefined,
    };

    const permit = rt.acquireOffloadPermit(patience);
    defer if (permit) rt.offload_permits.post(rt.io());

    job.call.future = rt.blocking.concurrent(Job.work, .{&job}) catch return error.NoThread;
    const self = s.current;
    if (comptime canBeCanceled(R)) {
        if (self.shouldCancel()) job.call.cancel();
        if (self.cancel.protection == .unblocked)
            self.waiting = .{ .custom = &job.call.interrupt };
    }
    while (@atomicLoad(u32, &job.call.done, .acquire) == 0) time.waitKernelFutex(s, &job.call.done, 0);
    self.waiting = .nothing;
    job.call.finish();

    if (comptime canBeCanceled(R)) {
        const canceled = switch (@typeInfo(R)) {
            .error_union => if (job.result) |_| false else |err| err == error.Canceled,
            else => job.result == error.Canceled,
        };
        // The request was delivered to the function, which reported it.
        if (canceled) {
            assert(self.cancel.requested);
            self.cancel.delivered = true;
        }
    }
    return job.result;
}

const Call = struct {
    interrupt: Scheduler.Fiber.Interrupt = .{ .call = interrupted },
    rt: *Runtime,
    done: u32 = 0,
    future: Io.Future(void) = undefined,
    /// `Io.Threaded` can only cancel and wait in one step, so another of its
    /// threads does that. Once this is set, `future` belongs to that thread.
    canceler: ?Io.Future(void) = null,

    fn interrupted(interrupt: *Scheduler.Fiber.Interrupt) void {
        const call: *Call = @fieldParentPtr("interrupt", interrupt);
        call.cancel();
    }

    fn cancel(call: *Call) void {
        if (call.canceler != null) return;
        const blocking = call.rt.blocking;
        call.canceler = blocking.concurrent(cancelFuture, .{ &call.future, blocking }) catch {
            // No thread to be had. Everybody has to wait until the call is
            // interrupted, but the call may depend on them to end without it.
            return call.future.cancel(blocking);
        };
    }

    fn cancelFuture(future: *Io.Future(void), io: Io) void {
        future.cancel(io);
    }

    /// The function has returned, so this blocks for a moment at most.
    fn finish(call: *Call) void {
        if (call.canceler) |*canceler| {
            canceler.await(call.rt.blocking);
        } else {
            call.future.await(call.rt.blocking);
        }
    }
};
