//! Writes the table in `docs/SLOTS.md`, or checks that it is up to date.
//!
//! usage: slots (--write|--check) PATH
const std = @import("std");
const Io = std.Io;
const zio = @import("zio");

pub fn main(init: std.process.Init) !void {
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);
    if (args.len != 3) return error.Usage;
    var text: Io.Writer.Allocating = .init(arena);
    const w = &text.writer;
    try w.writeAll(
        \\# Slots
        \\
        \\How each function of `std.Io.VTable` is implemented. Written by
        \\`zig build slots`.
        \\
        \\* native: by the scheduler and the ring.
        \\* direct: by a system call on the calling thread that does not wait for
        \\  other tasks, processes or peers.
        \\* offloaded: by `std.Io.Threaded` on another thread, while the task is
        \\  parked.
        \\
        \\| Slot | Kind |
        \\|---|---|
        \\
    );
    for (zio.Runtime.slots) |slot| try w.print("| `{s}` | {t} |\n", .{ slot.name, slot.kind });

    const cwd = Io.Dir.cwd();
    if (std.mem.eql(u8, args[1], "--write")) {
        try cwd.writeFile(init.io, .{ .sub_path = args[2], .data = text.written() });
    } else {
        const old = cwd.readFileAlloc(init.io, args[2], arena, .unlimited) catch "";
        if (!std.mem.eql(u8, old, text.written())) {
            std.debug.print("{s} is out of date, run `zig build slots`\n", .{args[2]});
            std.process.exit(1);
        }
    }
}
