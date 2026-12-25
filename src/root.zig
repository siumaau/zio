//! An event-driven implementation of `std.Io` for Linux, based on io_uring.
//!
//! ```
//! var runtime: zio.Runtime = undefined;
//! try runtime.init(gpa, .{});
//! defer runtime.deinit();
//! const io = runtime.io();
//! ```
const builtin = @import("builtin");

pub const Runtime = @import("Runtime.zig");

comptime {
    if (builtin.os.tag != .linux) @compileError("zio supports Linux only");
    if (builtin.single_threaded) @compileError("zio uses threads for blocking calls");
}

test {
    _ = @import("context.zig");
    _ = @import("StackPool.zig");
    _ = @import("Ring.zig");
    _ = Runtime;
}
