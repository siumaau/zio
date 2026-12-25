//! A TCP echo server.
//!
//!     zig build example -- 7000
const std = @import("std");
const Io = std.Io;
const zio = @import("zio");

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    const port = if (args.len > 1) try std.fmt.parseInt(u16, args[1], 10) else 7000;

    var runtime: zio.Runtime = undefined;
    try runtime.init(init.gpa, .{ .environ = init.minimal.environ });
    defer runtime.deinit();

    try serve(runtime.io(), .{ .ip4 = .loopback(port) });
}

// From here on nothing knows which `Io` it uses.

fn serve(io: Io, address: Io.net.IpAddress) !void {
    var server = try address.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    std.debug.print("listening on {f}\n", .{server.socket.address});

    var connections: Io.Group = .init;
    defer connections.cancel(io);
    while (true) {
        const stream = try server.accept(io);
        connections.concurrent(io, echo, .{ io, stream }) catch |err| {
            std.debug.print("connection refused: {t}\n", .{err});
            stream.close(io);
        };
    }
}

fn echo(io: Io, stream: Io.net.Stream) void {
    defer stream.close(io);
    var buffer: [4096]u8 = undefined;
    var reader = stream.reader(io, &buffer);
    var writer = stream.writer(io, &.{});
    while (true) {
        const bytes = reader.interface.peekGreedy(1) catch return;
        writer.interface.writeAll(bytes) catch return;
        reader.interface.toss(bytes.len);
    }
}
