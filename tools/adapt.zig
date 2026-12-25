//! Makes an upstream std test file use the `Io` under test.
//!
//! usage: adapt SUMS INPUT OUTPUT
//!
//! * Refuses an input that does not match its line in SUMS.
//! * Replaces every `testing.io` by the `Io` of the `backend` module.
//! * Repeats tests that upstream skips unconditionally, without the skip.
const std = @import("std");
const Io = std.Io;

const marker = "    if (true) return error.SkipZigTest;";
const replacement = "@import(\"backend\").io";

pub fn main(init: std.process.Init) !void {
    const io = init.io;
    const arena = init.arena.allocator();
    const args = try init.minimal.args.toSlice(arena);
    if (args.len != 4) return error.Usage;
    const cwd = Io.Dir.cwd();
    const sums = try cwd.readFileAlloc(io, args[1], arena, .unlimited);
    const source = try cwd.readFileAlloc(io, args[2], arena, .unlimited);

    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(source, &digest, .{});
    const line = try arena.print("{x}  {s}\n", .{ &digest, std.fs.path.basename(args[2]) });
    if (std.mem.find(u8, sums, line) == null) {
        std.debug.print("{s} does not match {s}\n", .{ args[2], args[1] });
        return error.HashMismatch;
    }

    var enabled: std.ArrayList(u8) = .empty;
    var rest: []const u8 = source;
    while (std.mem.find(u8, rest, marker)) |at| {
        const start = (std.mem.findLast(u8, rest[0..at], "\ntest \"") orelse return error.NoTest) + 1;
        const name_end = std.mem.findPos(u8, rest, start, "\" {\n") orelse return error.NoTest;
        const line_end = std.mem.findPos(u8, rest, at, "\n") orelse return error.NoTest;
        const end = (std.mem.findPos(u8, rest, at, "\n}\n") orelse return error.NoTest) + 3;
        try enabled.append(arena, '\n');
        try enabled.appendSlice(arena, rest[start..name_end]);
        try enabled.appendSlice(arena, " (enabled)");
        try enabled.appendSlice(arena, rest[name_end..at]);
        try enabled.appendSlice(arena, rest[line_end + 1 .. end]);
        rest = rest[end..];
    }

    const whole = try std.mem.concat(arena, u8, &.{ source, enabled.items });
    const once = try std.mem.replaceOwned(u8, arena, whole, "std.testing.io", replacement);
    const adapted = try std.mem.replaceOwned(u8, arena, once, "testing.io", replacement);
    if (std.mem.eql(u8, whole, adapted)) return error.NothingReplaced;
    try cwd.writeFile(io, .{ .sub_path = args[3], .data = adapted });
}
