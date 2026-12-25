//! Tests that must not pass, to show that the runner notices.
const std = @import("std");
const linux = std.os.linux;
const io = @import("backend").io;
const forwarded = @import("backend").forwarded;

test "passes" {}

test "reaches the backend" {
    const before = forwarded.load(.monotonic);
    try io.sleep(.zero, .awake);
    try std.testing.expectEqual(before + 1, forwarded.load(.monotonic));
}

test "is skipped" {
    return error.SkipZigTest;
}

test "fails" {
    return error.Failed;
}

test "crashes, panics: on purpose" {
    @panic("on purpose");
}

test "hangs" {
    try io.sleep(.fromSeconds(3600), .awake);
}

test "leaks memory" {
    _ = try std.testing.allocator.create(u32);
}

test "leaks a descriptor" {
    _ = linux.eventfd(0, 0);
}
