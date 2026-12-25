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
/// Stacks handed out and not returned.
live: usize = 0,

/// ReleaseFast and ReleaseSmall do not probe the stack, so a function whose
/// frame is larger than this could step over the region. It costs address
/// space only.
pub const guard_size = std.mem.alignForward(usize, 1024 * 1024, page_size_max);

pub const Stack = []align(std.heap.page_size_min) u8;

/// Kept at the top of a cached stack, where memory is already committed.
const Free = struct { next: ?*Free, stack: Stack };

pub fn init(stack_size: usize, max_cached: usize) StackPool {
    return .{
        .stack_size = std.mem.alignForward(usize, @max(stack_size, 64 * 1024), page_size_max),
        .max_cached = max_cached,
    };
}

pub fn deinit(pool: *StackPool) void {
    assert(pool.live == 0);
    while (pool.cached) |free| {
        pool.cached = free.next;
        unmap(free.stack);
    }
    pool.* = undefined;
}

pub fn acquire(pool: *StackPool) error{OutOfMemory}!Stack {
    const stack = if (pool.cached) |free| stack: {
        pool.cached = free.next;
        pool.cached_len -= 1;
        break :stack free.stack;
    } else try map(pool.stack_size);
    pool.live += 1;
    return stack;
}

/// Must not be called while running on `stack`.
pub fn release(pool: *StackPool, stack: Stack) void {
    pool.live -= 1;
    if (pool.cached_len == pool.max_cached) return unmap(stack);
    const free: *Free = @ptrFromInt(std.mem.alignBackward(
        usize,
        @intFromPtr(stack.ptr) + stack.len - @sizeOf(Free),
        @alignOf(Free),
    ));
    free.* = .{ .next = pool.cached, .stack = stack };
    pool.cached = free;
    pool.cached_len += 1;
}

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
