//! Stacks for fibers: address space is reserved up front, memory is committed
//! on first use, and a guard region below catches overflow.
const StackPool = @This();

const std = @import("std");
const assert = std.debug.assert;
const linux = std.os.linux;
const page_size_max = std.heap.page_size_max;

/// Usable size of every stack.
stack_size: usize,
/// How many unused stacks to keep.
max_cached: usize,
cached: ?*Free = null,
cached_len: usize = 0,
/// Shared with the pools of other threads, if there are any.
spare: ?*Spare = null,

/// ReleaseFast and ReleaseSmall do not probe the stack, so a function whose
/// frame is larger than this could step over the region. It costs address
/// space only.
pub const guard_size = std.mem.alignForward(usize, 1024 * 1024, page_size_max);

pub const Stack = []align(std.heap.page_size_min) u8;

/// Kept at the top of a cached stack, where memory is already committed.
const Free = struct {
    next: ?*Free,
    stack: Stack,
    /// Only for the first of a list in `Spare`.
    next_list: ?*Free = null,
    list_len: usize = 0,
};

pub fn init(stack_size: usize, max_cached: usize) StackPool {
    return .{
        .stack_size = std.mem.alignForward(usize, @max(stack_size, 64 * 1024), page_size_max),
        .max_cached = max_cached,
    };
}

pub fn deinit(pool: *StackPool) void {
    while (pool.cached) |free| {
        pool.cached = free.next;
        unmap(free.stack);
    }
    pool.* = undefined;
}

pub fn acquire(pool: *StackPool) error{OutOfMemory}!Stack {
    if (pool.cached == null) if (pool.spare) |spare| {
        pool.cached, pool.cached_len = spare.take();
    };
    const free = pool.cached orelse return map(pool.stack_size);
    pool.cached = free.next;
    pool.cached_len -= 1;
    return free.stack;
}

/// Must not be called while running on `stack`.
pub fn release(pool: *StackPool, stack: Stack) void {
    if (pool.cached_len == pool.max_cached) {
        const spare = pool.spare orelse return unmap(stack);
        if (pool.cached_len == 0 or !spare.give(pool.cached.?, pool.cached_len)) return unmap(stack);
        pool.cached = null;
        pool.cached_len = 0;
    }
    const free: *Free = @ptrFromInt(std.mem.alignBackward(
        usize,
        @intFromPtr(stack.ptr) + stack.len - @sizeOf(Free),
        @alignOf(Free),
    ));
    free.* = .{ .next = pool.cached, .stack = stack };
    pool.cached = free;
    pool.cached_len += 1;
}

/// Stacks move between threads in lists as long as the cache of one: some
/// threads start more tasks than they finish.
pub const Spare = struct {
    /// For the lock
    blocking: std.Io,
    mutex: std.Io.Mutex = .init,
    /// Number of stacks to keep.
    max: usize,
    len: usize = 0,
    lists: ?*Free = null,

    fn give(spare: *Spare, list: *Free, len: usize) bool {
        spare.mutex.lockUncancelable(spare.blocking);
        defer spare.mutex.unlock(spare.blocking);
        if (spare.len + len > spare.max) return false;
        spare.len += len;
        list.list_len = len;
        list.next_list = spare.lists;
        spare.lists = list;
        return true;
    }

    fn take(spare: *Spare) struct { ?*Free, usize } {
        spare.mutex.lockUncancelable(spare.blocking);
        defer spare.mutex.unlock(spare.blocking);
        const list = spare.lists orelse return .{ null, 0 };
        spare.lists = list.next_list;
        spare.len -= list.list_len;
        return .{ list, list.list_len };
    }

    /// Nobody may use it anymore.
    pub fn deinit(spare: *Spare) void {
        while (spare.take()[0]) |list| {
            var next: ?*Free = list;
            while (next) |free| {
                next = free.next;
                unmap(free.stack);
            }
        }
    }
};

pub fn map(stack_size: usize) error{OutOfMemory}!Stack {
    const len = guard_size + stack_size;
    const rc = linux.mmap(null, len, .{}, .{
        .TYPE = .PRIVATE,
        .ANONYMOUS = true,
        .NORESERVE = true,
        .STACK = true,
    }, -1, 0);
    if (linux.errno(rc) != .SUCCESS) return error.OutOfMemory;
    const base: [*]align(std.heap.page_size_min) u8 = @ptrFromInt(rc);
    const stack: Stack = @alignCast(base[guard_size..len]);
    if (linux.errno(linux.mprotect(stack.ptr, stack.len, .{ .READ = true, .WRITE = true })) != .SUCCESS) {
        _ = linux.munmap(base, len);
        return error.OutOfMemory;
    }
    return stack;
}

pub fn unmap(stack: Stack) void {
    const base = stack.ptr - guard_size;
    const rc = linux.munmap(@alignCast(base), guard_size + stack.len);
    assert(linux.errno(rc) == .SUCCESS);
}

test StackPool {
    var pool: StackPool = .init(1 << 20, 1);
    defer pool.deinit();
    const a = try pool.acquire();
    const b = try pool.acquire();
    a[0] = 1;
    b[b.len - 1] = 1;
    try std.testing.expect(a.ptr != b.ptr);
    pool.release(a);
    pool.release(b); // over the cache limit
    try std.testing.expectEqual(1, pool.cached_len);
    const c = try pool.acquire();
    try std.testing.expectEqual(a.ptr, c.ptr);
    pool.release(c);
}
