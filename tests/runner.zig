//! Runs every test in a process of its own and compares the outcomes with a
//! manifest, in which each line is an outcome and the name of a test:
//!
//!     pass Io_test.test.Group
//!
//! A test that is missing from the manifest or the program, or has another
//! outcome, fails the run. `online` stands for a test that needs the Internet:
//! it may pass or be skipped. With `--exceptions` instead of `--manifest`, tests
//! that are not listed have to pass.
const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const testing = std.testing;
const linux = std.os.linux;
const backend = @import("backend");

comptime {
    // Several upstream tests have nothing to do in such a build.
    if (builtin.single_threaded) @compileError("tests need threads");
}

const Outcome = enum(u8) {
    pass = 0,
    skip = 10,
    fail = 11,
    memory_leak = 12,
    descriptor_leak = 13,
    // Seen from the outside only.
    crash = 100,
    timeout = 101,
    online = 102,
};

pub const std_options: std.Options = .{
    // Tests of failing calls would be noisy otherwise.
    .unexpected_error_tracing = false,
    .enable_segfault_handler = true,
};

pub fn main(init: std.process.Init) !void {
    const args = try init.minimal.args.toSlice(init.arena.allocator());
    if (args.len == 3 and std.mem.eql(u8, args[1], "--child")) {
        const index = try std.fmt.parseInt(usize, args[2], 10);
        std.process.exit(@backingInt(child(init, builtin.test_functions[index])));
    }
    return parent(init, args);
}

fn child(init: std.process.Init, test_fn: std.lang.TestFn) Outcome {
    testing.environ = init.minimal.environ;
    testing.allocator_instance = .init(std.heap.page_allocator, .{
        .canary = @truncate(0x5a10_c0de_7e57_ab1e),
        .check_write_after_free = true,
    });
    // `std.testing.tmpDir` uses this one.
    testing.io_instance = .init(testing.allocator, .{ .environ = init.minimal.environ });
    openDescriptors(&descriptors_before);
    backend.setUp(testing.allocator, init.minimal.environ) catch |err| {
        std.debug.print("cannot set up the backend: {t}\n", .{err});
        return .fail;
    };
    const outcome: Outcome = if (test_fn.func()) |_| .pass else |err| switch (err) {
        error.SkipZigTest => .skip,
        else => failed: {
            std.debug.print("{t}\n", .{err});
            if (@errorReturnTrace()) |trace| std.debug.dumpErrorReturnTrace(trace);
            break :failed .fail;
        },
    };
    // The state after a failure is anyone's guess.
    if (outcome == .fail) return outcome;
    backend.tearDown();
    testing.io_instance.deinit();
    if (testing.allocator_instance.deinit() != 0) return .memory_leak;
    openDescriptors(&descriptors_after);
    if (!descriptors_before.eql(descriptors_after)) {
        var changed = descriptors_after.xorWith(descriptors_before).iterator(.{});
        while (changed.next()) |fd| std.debug.print("descriptor {d} was opened or closed\n", .{fd});
        return .descriptor_leak;
    }
    return outcome;
}

/// Enough for the usual limit on descriptors of a process and far beyond what
/// a test opens.
const Descriptors = std.StaticBitSet(1 << 14);
var descriptors_before: Descriptors = .empty;
var descriptors_after: Descriptors = .empty;

fn openDescriptors(set: *Descriptors) void {
    for (0..Descriptors.bit_length) |fd| {
        if (linux.errno(linux.fcntl(@intCast(fd), linux.F.GETFD, 0)) == .SUCCESS) set.set(fd);
    }
}

const Run = struct {
    index: usize,
    expected: Outcome,
    actual: Outcome = undefined,
    output: []const u8 = "",
};

fn parent(init: std.process.Init, args: []const [:0]const u8) !void {
    const arena = init.arena.allocator();
    const io = init.io;
    var manifest_path: ?[]const u8 = null;
    var complete = true;
    var filter: []const u8 = "";
    var repeat: usize = 1;
    // Temporary files go there. File systems behave differently in the ring.
    var cwd: std.process.Child.Cwd = .inherit;
    var seconds: i64 = 30;
    var jobs: usize = @max(1, (std.Thread.getCpuCount() catch 2) / 2);
    for (args[1..]) |arg| {
        if (std.mem.cutPrefix(u8, arg, "--manifest=")) |v| {
            manifest_path = v;
        } else if (std.mem.cutPrefix(u8, arg, "--exceptions=")) |v| {
            manifest_path = v;
            complete = false;
        } else if (std.mem.cutPrefix(u8, arg, "--filter=")) |v| {
            filter = v;
        } else if (std.mem.cutPrefix(u8, arg, "--repeat=")) |v| {
            repeat = try std.fmt.parseInt(usize, v, 10);
        } else if (std.mem.cutPrefix(u8, arg, "--timeout=")) |v| {
            seconds = try std.fmt.parseInt(i64, v, 10);
        } else if (std.mem.cutPrefix(u8, arg, "--cwd=")) |v| {
            cwd = .{ .path = v };
        } else if (std.mem.cutPrefix(u8, arg, "--jobs=")) |v| {
            jobs = try std.fmt.parseInt(usize, v, 10);
        } else {
            std.debug.print("unknown argument: {s}\n", .{arg});
            std.process.exit(2);
        }
    }

    var problems: usize = 0;
    var expected: std.StringHashMap(Outcome) = .init(arena);
    if (manifest_path) |path| {
        const text = try Io.Dir.cwd().readFileAlloc(io, path, arena, .unlimited);
        var lines = std.mem.tokenizeScalar(u8, text, '\n');
        while (lines.next()) |line| {
            if (line[0] == '#') continue;
            const outcome, const name = std.mem.cutScalar(u8, line, ' ') orelse return error.BadManifest;
            const entry = try expected.getOrPut(name);
            if (entry.found_existing) return error.DuplicateInManifest;
            entry.value_ptr.* = std.meta.stringToEnum(Outcome, outcome) orelse return error.BadManifest;
        }
    }

    var runs: std.ArrayList(Run) = .empty;
    for (builtin.test_functions, 0..) |t, i| {
        // An unnamed test only pulls in other files.
        if (std.mem.endsWith(u8, t.name, ".test_0")) continue;
        const outcome: Outcome = if (manifest_path == null)
            .pass
        else if (expected.fetchRemove(t.name)) |entry|
            entry.value
        else if (!complete)
            .pass
        else {
            std.debug.print("not in the manifest: {s}\n", .{t.name});
            problems += 1;
            continue;
        };
        if (std.mem.find(u8, t.name, filter) == null) continue;
        for (0..repeat) |_| try runs.append(arena, .{ .index = i, .expected = outcome });
    }
    var missing = expected.keyIterator();
    while (missing.next()) |name| {
        std.debug.print("in the manifest, but not a test: {s}\n", .{name.*});
        problems += 1;
    }

    const executable = try std.process.executablePathAlloc(io, arena);
    const timeout: Io.Timeout = .{ .duration = .{ .raw = .fromSeconds(seconds), .clock = .awake } };
    var next: std.atomic.Value(usize) = .init(0);
    var group: Io.Group = .init;
    defer group.cancel(io);
    for (0..@min(jobs, runs.items.len)) |_| {
        try group.concurrent(io, work, .{ init.gpa, io, executable, cwd, timeout, runs.items, &next });
    }
    try group.await(io);

    var counts: std.EnumArray(Outcome, usize) = .initFill(0);
    for (runs.items) |run| {
        counts.getPtr(run.actual).* += 1;
        const as_expected = run.actual == run.expected or
            (run.expected == .online and (run.actual == .pass or run.actual == .skip));
        const name = builtin.test_functions[run.index].name;
        if (as_expected) {
            if (run.actual != .pass) std.debug.print("{t}, as expected: {s}\n", .{ run.actual, name });
            continue;
        }
        problems += 1;
        std.debug.print("{t} instead of {t}: {s}\n{s}\n", .{ run.actual, run.expected, name, run.output });
    }
    std.debug.print("{d} runs:", .{runs.items.len});
    for (std.enums.values(Outcome)) |o| {
        if (counts.get(o) != 0) std.debug.print(" {d} {t}", .{ counts.get(o), o });
    }
    std.debug.print("; {d} problems\n", .{problems});
    if (runs.items.len == 0) return error.NoTests;
    if (problems != 0) std.process.exit(1);
}

fn work(
    gpa: std.mem.Allocator,
    io: Io,
    executable: []const u8,
    cwd: std.process.Child.Cwd,
    timeout: Io.Timeout,
    runs: []Run,
    next: *std.atomic.Value(usize),
) void {
    while (true) {
        const i = next.fetchAdd(1, .monotonic);
        if (i >= runs.len) return;
        const run = &runs[i];
        var buffer: [20]u8 = undefined;
        const index = std.mem.print(&buffer, "{d}", .{run.index}) catch unreachable;
        const result = std.process.run(gpa, io, .{
            .argv = &.{ executable, "--child", index },
            .timeout = timeout,
            .cwd = cwd,
        }) catch |err| {
            run.actual = if (err == error.Timeout) .timeout else .crash;
            run.output = @errorName(err);
            continue;
        };
        gpa.free(result.stdout);
        run.actual = switch (result.term) {
            .exited => |code| std.enums.fromInt(Outcome, code) orelse .crash,
            else => .crash,
        };
        // It has to be the crash that the test is about.
        const name = builtin.test_functions[run.index].name;
        if (run.actual == .crash) if (std.mem.cut(u8, name, "panics: ")) |parts| {
            if (std.mem.find(u8, result.stderr, parts[1]) == null) run.actual = .fail;
        };
        if (run.actual == run.expected) gpa.free(result.stderr) else run.output = result.stderr;
    }
}
