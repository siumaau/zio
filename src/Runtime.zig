//! An event-driven implementation of `std.Io` for Linux.
//!
//! The thread that calls `init` becomes the first worker, and its own stack the
//! first fiber. Tasks are fibers on the threads of the workers. Any thread may
//! use the `Io`, see `tasks.zig` for what that means for tasks.
const Runtime = @This();

const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const assert = std.debug.assert;

pub const Ring = @import("Ring.zig");
pub const Scheduler = @import("Scheduler.zig");
const Futex = @import("Futex.zig");
const Mailbox = @import("Mailbox.zig");
const StackPool = @import("StackPool.zig");
const batch = @import("batch.zig");
const files = @import("files.zig");
const net = @import("net.zig");
const operations = @import("operations.zig");
const process = @import("process.zig");
const tasks = @import("tasks.zig");
const time = @import("time.zig");
const slot = @import("offload.zig").slot;

gpa: Allocator,
/// Of the thread that called `init`.
scheduler: Scheduler,
/// The other workers.
workers: []Worker = &.{},
/// Tasks that have been neither awaited nor, in a group, finished.
live: std.atomic.Value(usize) = .init(0),
/// All workers have started. Until then they must not look at `workers`.
complete: std.atomic.Value(bool) = .init(false),
/// How many workers were summoned and are searching for tasks. See `Offers`.
searching: std.atomic.Value(u32) = .init(0),
max_tasks: usize,
placement: Options.Placement,
spare_stacks: StackPool.Spare,
group_locks: [group_lock_count]Io.Mutex = @splat(.init),
futex: Futex,
/// Runs what the ring cannot do, and all calls from other threads.
threaded: Io.Threaded,
/// `threaded.io()`
blocking: Io,
offload_permits: Io.Semaphore,
stderr: process.StderrLock = .{},

const group_lock_count = 64;

const Worker = struct {
    scheduler: Scheduler,
    thread: std.Thread,
    started: Io.Event = .unset,
    result: InitError!void = undefined,
    stop: Mailbox.Message = .{ .run = stopped },
    stopping: bool = false,
    idle: Io.Event = .unset,
    /// Set when all workers are `idle`.
    leave: Io.Event = .unset,

    fn run(w: *Worker, rt: *Runtime, options: Scheduler.Options) void {
        w.result = w.scheduler.init(rt, options);
        w.started.set(rt.blocking);
        w.result catch return;
        while (!w.stopping) w.scheduler.park();
        // Another worker may have posted a message that has arrived, but still
        // be busy with the mailbox. It is done when it gets to its own stop.
        w.idle.set(rt.blocking);
        w.leave.waitUncancelable(rt.blocking);
        w.scheduler.deinit();
    }

    fn stopped(message: *Mailbox.Message, s: *Scheduler) void {
        const w: *Worker = @fieldParentPtr("stop", message);
        w.stopping = true;
        s.wake(&s.main);
    }
};

pub const Options = struct {
    /// Number of threads that run tasks, including the one that calls `init`.
    /// With one, tasks run one at a time and switch only inside calls to the
    /// `Io`. With more they run in parallel, and need locks for what they share.
    /// A task stays on the thread on which it starts.
    workers: usize = 1,
    placement: Placement = .balanced,
    /// Address space reserved for the stack of each task. Memory is committed
    /// when it is first used. Overflow hits a guard region and is fatal.
    stack_size: usize = std.Thread.SpawnConfig.default_stack_size,
    /// How many stacks of finished tasks to keep for reuse. They keep the
    /// memory that was committed, usually a few pages each. Mapping a stack
    /// anew takes far longer than starting a task on a cached one. Several
    /// workers share the number.
    cached_stacks: usize = 1024,
    /// Beyond this number of tasks `Io.async` runs its function at once and
    /// `Io.concurrent` returns `error.ConcurrencyUnavailable`.
    max_tasks: usize = 1 << 14,
    /// Entries of the submission queue. Rounded up to a power of two between 2
    /// and 32768. This is not a limit on concurrent operations.
    ring_entries: u16 = 256,
    /// Number of threads for blocking calls. Exceeded temporarily when all of
    /// them have been busy for a while, since they may wait for one another.
    offload_limit: usize = 64,
    /// See `Io.Threaded.InitOptions.argv0`.
    argv0: Io.Threaded.Argv0 = .empty,
    /// See `Io.Threaded.InitOptions.environ`.
    environ: std.process.Environ = .empty,

    pub const Placement = enum {
        /// On whichever worker takes it first, or on one with fewer tasks.
        balanced,
        /// Always on another worker. For tests.
        scattered,
    };
};

pub const InitError = Ring.InitError;

/// `rt` must not move afterwards. `gpa` must be thread-safe.
pub fn init(rt: *Runtime, gpa: Allocator, options: Options) InitError!void {
    rt.* = .{
        .gpa = gpa,
        .scheduler = undefined,
        .max_tasks = options.max_tasks,
        .placement = options.placement,
        .spare_stacks = .{ .blocking = rt.threaded.io(), .max = options.cached_stacks / 2 },
        .futex = .{ .blocking = rt.threaded.io() },
        .threaded = .init(gpa, .{ .argv0 = options.argv0, .environ = options.environ }),
        .blocking = rt.threaded.io(),
        .offload_permits = .{ .permits = @max(options.offload_limit, 1) },
    };
    errdefer rt.threaded.deinit();
    const others = @max(options.workers, 1) - 1;
    const scheduler_options: Scheduler.Options = .{
        .stack_size = options.stack_size,
        .cached_stacks = if (others == 0) options.cached_stacks else (options.cached_stacks / 2 + others) / (others + 1),
        .ring_entries = options.ring_entries,
    };
    try rt.scheduler.init(rt, scheduler_options);
    errdefer rt.scheduler.deinit();
    if (others == 0) return;

    const workers = gpa.alloc(Worker, others) catch return error.SystemResources;
    errdefer gpa.free(workers);
    var started: usize = 0;
    var result: InitError!void = for (workers) |*w| {
        w.* = .{ .scheduler = undefined, .thread = undefined };
        w.thread = std.Thread.spawn(.{}, Worker.run, .{ w, rt, scheduler_options }) catch
            break error.SystemResources;
        started += 1;
    } else {};
    for (workers[0..started]) |*w| {
        w.started.waitUncancelable(rt.blocking);
        w.result catch |err| {
            result = err;
        };
    }
    result catch |err| {
        rt.stopWorkers(workers[0..started]);
        return err;
    };
    rt.workers = workers;
    rt.complete.store(true, .seq_cst);
}

fn stopWorkers(rt: *Runtime, workers: []Worker) void {
    for (workers) |*w| if (w.result) |_| w.scheduler.mailbox.post(&w.stop) else |_| {};
    for (workers) |*w| if (w.result) |_| w.idle.waitUncancelable(rt.blocking) else |_| {};
    for (workers) |*w| w.leave.set(rt.blocking);
    for (workers) |*w| w.thread.join();
}

/// Must be called from the first fiber, after every task was awaited or
/// canceled. Panics otherwise. Other threads must have stopped using the `Io`.
pub fn deinit(rt: *Runtime) void {
    rt.scheduler.checkDeinit();
    if (rt.live.load(.acquire) != 0) @panic("tasks were neither awaited nor canceled");
    rt.stopWorkers(rt.workers);
    rt.gpa.free(rt.workers);
    rt.workers = &.{};
    rt.scheduler.deinit();
    rt.spare_stacks.deinit();
    rt.threaded.deinit();
    rt.* = undefined;
}

pub fn io(rt: *Runtime) Io {
    // The same as that of `blocking`: `std.Progress` compares it when a
    // child process is spawned.
    return .{ .userdata = &rt.threaded, .vtable = &vtable };
}

pub fn from(userdata: ?*anyopaque) *Runtime {
    const threaded: *Io.Threaded = @ptrCast(@alignCast(userdata.?));
    return @alignCast(@fieldParentPtr("threaded", threaded));
}

/// Whether the calling thread is one of the workers, and so runs a fiber.
pub fn isOwner(rt: *const Runtime) bool {
    const s = Scheduler.active orelse return false;
    return s.runtime == rt;
}

/// The scheduler of the calling thread, which must be a worker.
pub fn current(rt: *const Runtime) *Scheduler {
    const s = Scheduler.active.?;
    assert(s.runtime == rt);
    return s;
}

/// Whether tasks can run at the same time.
pub fn isParallel(rt: *const Runtime) bool {
    return rt.workers.len != 0;
}

/// Worker number `index`, starting with the first one.
pub fn schedulerAt(rt: *Runtime, index: usize) *Scheduler {
    return if (index == 0) &rt.scheduler else &rt.workers[index - 1].scheduler;
}

/// Protects the members of a group. It is not in the group, because that may be
/// gone once its last member has been removed. Never held together with another
/// one, and not for long: at most while a message is posted to each member.
pub fn groupLock(rt: *Runtime, group: *const Io.Group) *Io.Mutex {
    const hash = (@as(u64, @intFromPtr(group)) >> 3) *% 0x9e3779b97f4a7c15;
    return &rt.group_locks[@intCast((hash >> 32) % group_lock_count)];
}

/// Waits up to `patience` for a permit. The caller goes ahead in any case, and
/// returns the permit if it got one. Not a cancelation point.
pub fn acquireOffloadPermit(rt: *Runtime, patience: Io.Timeout) bool {
    const protection = &rt.current().current.cancel.protection;
    const saved = protection.*;
    protection.* = .blocked;
    defer protection.* = saved;
    rt.offload_permits.waitTimeout(rt.io(), patience) catch |err| switch (err) {
        error.Canceled => unreachable, // protected
        error.Timeout => return false,
    };
    return true;
}

/// How a slot is implemented.
pub const Kind = enum {
    /// By the scheduler and the ring.
    native,
    /// By a system call on the calling thread that does not wait for other
    /// tasks, processes, peers or, in general, the disk.
    direct,
    /// By a blocking call on another thread, while the task is parked.
    offloaded,
};

pub const Slot = struct { name: []const u8, kind: Kind };

/// Every slot of `Io.VTable` in order.
pub const slots: [@typeInfo(Io.VTable).@"struct".field_names.len]Slot = slots: {
    @setEvalBranchQuota(100_000);
    var list: [@typeInfo(Io.VTable).@"struct".field_names.len]Slot = undefined;
    for (@typeInfo(Io.VTable).@"struct".field_names, &list) |name, *s| {
        s.* = .{ .name = name, .kind = kindOf(name) };
    }
    break :slots list;
};

fn kindOf(comptime name: []const u8) Kind {
    for (direct_slots) |direct| if (std.mem.eql(u8, direct, name)) return .direct;
    // Written here, but blocking.
    for (.{ "dirSetFileOwner", "netLookup" }) |blocking| if (std.mem.eql(u8, blocking, name)) return .offloaded;
    if (@hasDecl(own, name)) return .native;
    // Offloading is right for anything a new version of std adds.
    return .offloaded;
}

/// Slots with an implementation here.
const own = struct {
    pub const crashHandler = tasks.crashHandler;
    pub const async = tasks.async;
    pub const concurrent = tasks.concurrent;
    pub const await = tasks.await;
    pub const cancel = tasks.cancel;
    pub const groupAsync = tasks.groupAsync;
    pub const groupConcurrent = tasks.groupConcurrent;
    pub const groupAwait = tasks.groupAwait;
    pub const groupCancel = tasks.groupCancel;
    pub const recancel = tasks.recancel;
    pub const swapCancelProtection = tasks.swapCancelProtection;
    pub const checkCancel = tasks.checkCancel;
    pub const futexWait = time.futexWait;
    pub const futexWaitUncancelable = time.futexWaitUncancelable;
    pub const futexWake = time.futexWake;
    pub const sleep = time.sleep;
    pub const operate = operations.operate;
    pub const batchAwaitAsync = batch.awaitAsync;
    pub const batchAwaitConcurrent = batch.awaitConcurrent;
    pub const batchCancel = batch.cancel;
    pub const dirSetFileOwner = files.dirSetFileOwner;
    pub const fileReadPositional = operations.fileReadPositional;
    pub const fileWritePositional = operations.fileWritePositional;
    pub const fileSync = operations.fileSync;
    pub const netAccept = net.accept;
    pub const netConnectIp = net.connectIp;
    pub const netConnectUnix = net.connectUnix;
    pub const netInterfaceName = net.interfaceName;
    pub const netLookup = net.lookup;
    pub const childWait = process.childWait;
    pub const lockStderr = process.lockStderr;
    pub const tryLockStderr = process.tryLockStderr;
    pub const unlockStderr = process.unlockStderr;
};

const direct_slots = [_][]const u8{
    "dirClose",
    "fileClose",
    "fileSeekBy",
    "fileSeekTo",
    "fileIsTty",
    "fileEnableAnsiEscapeCodes",
    "fileSupportsAnsiEscapeCodes",
    "fileUnlock",
    "fileTryLock",
    "processCurrentPath",
    "progressParentFile",
    "inheritParentDir",
    "inheritParentFile",
    "now",
    "clockResolution",
    "random",
    "randomSecure",
    "netListenIp",
    "netBindIp",
    "netListenUnix",
    "netSocketCreatePair",
    "netClose",
    "netShutdown",
    "netInterfaceNameResolve",
    "netInterfaceName",
    // Replaces the process, so there is nothing left to stall.
    "processReplace",
};

const vtable: Io.VTable = vtable: {
    @setEvalBranchQuota(100_000);
    var v: Io.VTable = undefined;
    for (slots) |s| @field(v, s.name) = if (@hasDecl(own, s.name))
        @field(own, s.name)
    else switch (s.kind) {
        .native => unreachable,
        .direct => slot(s.name, .direct),
        .offloaded => slot(s.name, .offloaded),
    };
    break :vtable v;
};
