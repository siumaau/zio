//! The interface that `tests/runner.zig` expects, for each runtime.
const std = @import("std");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const options = @import("options");
const forward = @import("forward");

pub const name = @tagName(options.backend) ++ (if (options.single) "-single" else "");

const implementation = switch (options.backend) {
    .zio => struct {
        const zio = @import("zio");
        var runtime: zio.Runtime = undefined;

        fn setUp(gpa: Allocator, environ: std.process.Environ) !Io {
            const workers = if (options.single) 1 else try std.Thread.getCpuCount();
            try runtime.init(gpa, .{ .environ = environ, .workers = workers });
            return runtime.io();
        }

        fn tearDown() void {
            runtime.deinit();
        }
    },
    .threaded => struct {
        var runtime: Io.Threaded = undefined;

        fn setUp(gpa: Allocator, environ: std.process.Environ) !Io {
            runtime = .init(gpa, .{ .environ = environ });
            return runtime.io();
        }

        fn tearDown() void {
            runtime.deinit();
        }
    },
    .lalinsky => struct {
        const zio = @import("runtime");
        var runtime: *zio.Runtime = undefined;

        fn setUp(gpa: Allocator, _: std.process.Environ) !Io {
            runtime = try .init(gpa, .{ .executors = if (options.single) .exact(1) else .auto });
            return runtime.io();
        }

        fn tearDown() void {
            runtime.deinit();
        }
    },
    .reactor => struct {
        const reactor = @import("runtime");
        var runtime: reactor.Runtime = undefined;

        fn setUp(gpa: Allocator, _: std.process.Environ) !Io {
            try runtime.init(gpa, if (options.single) .{ .workers = 0 } else .{});
            errdefer runtime.deinit();
            try runtime.start();
            return runtime.io();
        }

        fn tearDown() void {
            runtime.deinit();
        }
    },
};

/// The `Io` of the runtime itself. Valid after `setUp`.
pub var direct: Io = undefined;

pub fn setUp(gpa: Allocator, environ: std.process.Environ) !void {
    direct = try implementation.setUp(gpa, environ);
}

pub const tearDown = implementation.tearDown;

/// The upstream tests need a constant.
pub const io: Io = .{ .userdata = null, .vtable = &vtable };
const vtable = forward.table(struct {
    pub fn call(comptime slot: []const u8, args: anytype) forward.Result(slot) {
        var actual = args;
        actual[0] = direct.userdata;
        return @call(.auto, @field(direct.vtable, slot), actual);
    }
});
