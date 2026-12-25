//! The `Io` under test. It is a compile-time constant because the upstream
//! tests use it from functions nested in a test.
const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const zio = @import("zio");
pub const forward = @import("forward.zig");
const options = @import("options");

const implementation = switch (options.backend) {
    .zio => Native,
    .threaded => Threaded,
    .forwarding => Forwarding(false),
    .no_concurrency => Forwarding(true),
};

pub const io: Io = implementation.io;
pub const setUp = implementation.setUp;
pub const tearDown = implementation.tearDown;
/// Number of threads that run tasks
pub const workers = options.workers;
pub const placement = @field(zio.Runtime.Options.Placement, options.placement);
/// Calls that went through a table of `forward.zig`.
pub const forwarded = if (@hasDecl(implementation, "calls")) &implementation.calls else {};
/// The runtime under test, for tests that look behind the interface.
pub const runtime = &Native.runtime;

const Native = struct {
    var runtime: zio.Runtime = undefined;
    const io = Native.runtime.io();

    fn setUp(gpa: Allocator, environ: std.process.Environ) !void {
        try Native.runtime.init(gpa, .{
            .environ = environ,
            .ring_entries = options.ring_entries,
            .workers = options.workers,
            .placement = placement,
        });
    }

    fn tearDown() void {
        Native.runtime.deinit();
    }
};

const Threaded = struct {
    var instance: Io.Threaded = undefined;
    const io = instance.io();

    fn setUp(gpa: Allocator, environ: std.process.Environ) !void {
        instance = .init(gpa, .{ .environ = environ });
    }

    fn tearDown() void {
        instance.deinit();
    }
};

/// Passes every call on to `Io.Threaded` through a table of its own, to show
/// that the tests reach the `Io` they are given.
fn Forwarding(comptime without_concurrency: bool) type {
    return struct {
        pub var calls: std.atomic.Value(usize) = .init(0);
        const io: Io = .{ .userdata = &Threaded.instance, .vtable = &vtable };

        const setUp = Threaded.setUp;

        fn tearDown() void {
            Threaded.tearDown();
            if (options.verbose) std.debug.print("{d} calls forwarded\n", .{calls.load(.monotonic)});
        }

        const vtable: Io.VTable = vtable: {
            var v = forward.table(@This());
            if (without_concurrency) {
                v.concurrent = refuseConcurrent;
                v.groupConcurrent = refuseGroupConcurrent;
                v.groupAsync = groupAsyncEager;
            }
            break :vtable v;
        };

        pub fn call(comptime name: []const u8, args: anytype) forward.Result(name) {
            _ = calls.fetchAdd(1, .monotonic);
            return @call(.auto, @field(Threaded.io.vtable, name), args);
        }

        fn refuseConcurrent(
            _: ?*anyopaque,
            _: usize,
            _: std.mem.Alignment,
            _: []const u8,
            _: std.mem.Alignment,
            _: *const fn (*const anyopaque, *anyopaque) void,
        ) Io.ConcurrentError!*Io.AnyFuture {
            return error.ConcurrencyUnavailable;
        }

        /// Tests that fail return without awaiting their group. A thread would
        /// still write to it, on a stack that is used for something else.
        fn groupAsyncEager(
            _: ?*anyopaque,
            _: *Io.Group,
            context: []const u8,
            _: std.mem.Alignment,
            start: *const fn (*const anyopaque) void,
        ) void {
            start(context.ptr);
        }

        fn refuseGroupConcurrent(
            _: ?*anyopaque,
            _: *Io.Group,
            _: []const u8,
            _: std.mem.Alignment,
            _: *const fn (*const anyopaque) void,
        ) Io.ConcurrentError!void {
            return error.ConcurrencyUnavailable;
        }
    };
}
