//! Runs random programs on the runtime and on `std.Io.Threaded`, which have to
//! see the same.
//!
//!     zig build test-random -- --seconds=60 --workers=4
//!
//! A program is a tree of tasks. Each of them does what its seed says, and keeps
//! a log of all results and errors. What it does has only one correct outcome,
//! no matter how tasks take turns, so the logs must be equal. If they are not,
//! `--seed` with `--count=1` repeats the program.
const std = @import("std");
const Io = std.Io;
const net = Io.net;
const linux = std.os.linux;
const zio = @import("zio");
const Allocator = std.mem.Allocator;

pub const std_options: std.Options = .{ .unexpected_error_tracing = false };

const Options = struct {
    /// Number of programs, unless `seconds` is given.
    count: u64 = 150,
    seconds: u32 = 0,
    seed: u64 = 1,
    workers: u16 = 1,
    /// Few tasks at a time, so that some run inline.
    max_tasks: usize = 10_000,
    /// Seconds that a program may take.
    hang: u32 = 60,
    verbose: u1 = 0,
};
var options: Options = .{};
var current_seed: std.atomic.Value(u64) = .init(0);
var programs: std.atomic.Value(u64) = .init(0);

pub fn main(init: std.process.Init) !void {
    for ((try init.minimal.args.toSlice(init.arena.allocator()))[1..]) |argument| try parse(argument);
    var safe: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{});
    const gpa = safe.allocator();
    const watchdog = try std.Thread.spawn(.{}, watch, .{init.io});
    watchdog.detach();

    var name_buffer: [64]u8 = undefined;
    const root = try std.mem.print(&name_buffer, ".zig-cache/tmp/random-{d}", .{linux.getpid()});
    const cwd = Io.Dir.cwd();
    try cwd.createDirPath(init.io, root);
    defer cwd.deleteTree(init.io, root) catch {};
    {
        var runtime: zio.Runtime = undefined;
        try runtime.init(gpa, .{
            .environ = init.minimal.environ,
            .workers = options.workers,
            .max_tasks = options.max_tasks,
        });
        defer runtime.deinit();
        var threaded: Io.Threaded = .init(gpa, .{ .environ = init.minimal.environ });
        defer threaded.deinit();

        const start = Io.Timestamp.now(init.io, .awake);
        var steps: usize = 0;
        var seed = options.seed;
        while (true) : (seed += 1) {
            if (options.seconds != 0) {
                if (start.untilNow(init.io, .awake).toSeconds() >= options.seconds) break;
            } else if (seed - options.seed == options.count) break;
            current_seed.store(seed, .monotonic);
            const expected = try run(gpa, threaded.io(), init.io, root, seed);
            defer gpa.free(expected);
            const actual = try run(gpa, runtime.io(), init.io, root, seed);
            defer gpa.free(actual);
            if (runtime.live.load(.acquire) != 0) return error.TasksLeft;
            if (options.verbose != 0) std.debug.print("{s}", .{actual});
            if (!std.mem.eql(u8, expected, actual)) {
                report(seed, expected, actual);
                cwd.deleteTree(init.io, root) catch {};
                std.process.exit(1);
            }
            steps += std.mem.countScalar(u8, actual, '\n');
            _ = programs.fetchAdd(1, .monotonic);
        }
        std.debug.print("{d} programs with {d} results, from seed {d}\n", .{
            programs.load(.monotonic), steps, options.seed,
        });
    }
    if (safe.deinit() != 0) return error.Leak;
}

fn parse(argument: []const u8) !void {
    inline for (@typeInfo(Options).@"struct".field_names) |name| {
        const prefix = "--" ++ name ++ "=";
        if (std.mem.startsWith(u8, argument, prefix)) {
            @field(options, name) = try std.fmt.parseInt(@FieldType(Options, name), argument[prefix.len..], 10);
            return;
        }
    }
    std.debug.print("unknown argument: {s}\n", .{argument});
    return error.InvalidArgument;
}

fn watch(io: Io) void {
    var last: u64 = 0;
    while (true) {
        io.sleep(.fromSeconds(options.hang), .awake) catch return;
        const now = programs.load(.monotonic);
        if (now == last) {
            std.debug.print("the program with seed {d} hangs\n", .{current_seed.load(.monotonic)});
            std.process.abort();
        }
        last = now;
    }
}

fn report(seed: u64, expected: []const u8, actual: []const u8) void {
    std.debug.print("different outcomes with --seed={d}\n", .{seed});
    var a = std.mem.splitScalar(u8, expected, '\n');
    var b = std.mem.splitScalar(u8, actual, '\n');
    var number: usize = 1;
    while (true) : (number += 1) {
        const x = a.next();
        const y = b.next();
        if (x == null and y == null) return;
        if (x != null and y != null and std.mem.eql(u8, x.?, y.?)) continue;
        std.debug.print("line {d}\n  Threaded: {s}\n  zio:      {s}\n", .{ number, x orelse "(end)", y orelse "(end)" });
        return;
    }
}

/// Returns the log.
fn run(gpa: Allocator, io: Io, other: Io, root: []const u8, seed: u64) ![]u8 {
    const cwd = Io.Dir.cwd();
    var dir = try cwd.openDir(other, root, .{});
    defer dir.close(other);
    var task: Task = .{ .gpa = gpa, .io = io, .parent = dir, .seed = seed, .depth = 3, .log = .init(gpa) };
    errdefer task.log.deinit();
    task.main();
    return task.log.toOwnedSlice();
}

const Task = struct {
    gpa: Allocator,
    io: Io,
    parent: Io.Dir,
    seed: u64,
    depth: u8,
    log: Io.Writer.Allocating,

    fn main(t: *Task) void {
        t.body() catch |err| t.print("ended with {t}", .{err});
    }

    fn print(t: *Task, comptime format: []const u8, arguments: anytype) void {
        t.log.writer.print("{x} " ++ format ++ "\n", .{t.seed} ++ arguments) catch @panic("out of memory");
    }

    /// Logs the result of a call.
    fn note(t: *Task, comptime what: []const u8, result: anytype) void {
        if (result) |value| switch (@TypeOf(value)) {
            void => t.print(what ++ " done", .{}),
            else => t.print(what ++ " {any}", .{value}),
        } else |err| t.print(what ++ " {t}", .{err});
    }

    fn body(t: *Task) !void {
        var prng: std.Random.DefaultPrng = .init(t.seed);
        const random = prng.random();
        var name_buffer: [32]u8 = undefined;
        const name = try std.mem.print(&name_buffer, "{x}", .{t.seed});
        try t.parent.createDir(t.io, name, .default_dir);
        defer t.parent.deleteTree(t.io, name) catch |err| t.print("cleaning up {t}", .{err});
        var dir = try t.parent.openDir(t.io, name, .{ .iterate = true });
        defer dir.close(t.io);
        for (0..random.intRangeAtMost(usize, 1, 8)) |_| {
            switch (random.uintLessThan(u8, 10)) {
                0, 1 => try t.files(random, dir),
                2 => t.names(random, dir),
                3, 4 => if (t.depth != 0) try t.children(random, dir),
                5 => try t.canceled(random),
                6 => try t.queue(random),
                7 => try t.locks(random),
                8 => try t.transfer(random),
                9 => try t.batch(random),
                else => unreachable,
            }
            try t.io.checkCancel();
        }
    }

    /// Reads and writes at random places, in random pieces.
    fn files(t: *Task, random: std.Random, dir: Io.Dir) !void {
        const io = t.io;
        const mode = random.enumValue(Io.Dir.OpenFileOptions.Mode);
        const created = dir.createFile(io, "data", .{ .truncate = random.boolean() });
        if (created) |f| f.close(io) else |err| return t.print("create {t}", .{err});
        const file = dir.openFile(io, "data", .{ .mode = mode }) catch |err| return t.print("open {t}", .{err});
        defer file.close(io);
        var bytes: [9000]u8 = undefined;
        random.bytes(&bytes);
        for (0..random.intRangeAtMost(usize, 1, 20)) |_| {
            const place: u64 = random.uintLessThan(u32, 20_000);
            var pieces: [3][]u8 = undefined;
            var rest: []u8 = &bytes;
            for (&pieces) |*piece| {
                const len = if (random.uintLessThan(u8, 5) == 0) 0 else random.uintLessThan(usize, 3000);
                piece.* = rest[0..len];
                rest = rest[len..];
            }
            const data: []const []u8 = pieces[0..random.uintAtMost(usize, 3)];
            switch (random.uintLessThan(u8, 9)) {
                0, 1 => {
                    // Without a header or data, the two differ in what they accept.
                    const n = file.writeStreaming(io, "header", if (data.len == 0) &.{""} else data, 1);
                    t.note("write", n);
                },
                2 => t.note("write splat", file.writeStreaming(io, "", &.{ "ab", "xyz" }, random.uintAtMost(usize, 4))),
                3 => if (data.len != 0) t.note("write at", file.writePositional(io, data, place)),
                4, 5 => {
                    @memset(&bytes, 0);
                    t.note("read", file.readStreaming(io, data));
                    t.print("got {x}", .{std.hash.Wyhash.hash(0, &bytes)});
                },
                6 => {
                    @memset(&bytes, 0);
                    t.note("read at", file.readPositional(io, data, place));
                    t.print("got {x}", .{std.hash.Wyhash.hash(0, &bytes)});
                },
                7 => t.note("set length", file.setLength(io, place)),
                8 => t.note("length", file.length(io)),
                else => unreachable,
            }
        }
        if (random.uintLessThan(u8, 8) == 0) t.note("sync", file.sync(io));
        const contents = try dir.readFileAlloc(io, "data", t.gpa, .unlimited);
        defer t.gpa.free(contents);
        t.print("contents {d} {x}", .{ contents.len, std.hash.Wyhash.hash(0, contents) });
    }

    /// Whatever can be done with names, sensible or not.
    fn names(t: *Task, random: std.Random, dir: Io.Dir) void {
        const io = t.io;
        const all = [_][]const u8{ "a", "b", "c", "a/b", "b/a", "a/b/c", "", "data", "missing/a", "\x01" };
        for (0..random.intRangeAtMost(usize, 1, 25)) |_| {
            const x = all[random.uintLessThan(usize, all.len)];
            const y = all[random.uintLessThan(usize, all.len)];
            t.print("{s} {s}:", .{ x, y });
            // `std` takes moving a directory into itself for a bug.
            const nested = std.mem.findScalar(u8, y, '/') != null;
            switch (random.uintLessThan(u8, 12)) {
                0 => t.note("createDir", dir.createDir(io, x, .default_dir)),
                1 => if (x.len != 0) t.note("createDirPath", dir.createDirPathStatus(io, x, .default_dir)),
                2 => t.note("writeFile", dir.writeFile(io, .{ .sub_path = x, .data = y, .flags = .{ .exclusive = random.boolean() } })),
                3 => t.note("deleteFile", dir.deleteFile(io, x)),
                4 => t.note("deleteDir", dir.deleteDir(io, x)),
                5 => if (!nested) t.note("rename", dir.rename(x, dir, y, io)),
                6 => if (!nested) t.note("renamePreserve", dir.renamePreserve(x, dir, y, io)),
                7 => t.note("symLink", dir.symLink(io, y, x, .{})),
                8 => t.note("hardLink", dir.hardLink(x, dir, y, io, .{})),
                9 => {
                    var buffer: [100]u8 = undefined;
                    if (dir.readLink(io, x, &buffer)) |n| t.print("readLink {s}", .{buffer[0..n]}) else |err| t.print("readLink {t}", .{err});
                },
                10 => if (dir.statFile(io, x, .{ .follow_symlinks = random.boolean() })) |stat| {
                    // The size of a directory is a matter of the file system.
                    t.print("stat {t} {d} {o}", .{ stat.kind, if (stat.kind == .file) stat.size else 0, stat.permissions.toMode() });
                } else |err| t.print("stat {t}", .{err}),
                11 => {
                    var sum: u64 = 0;
                    var n: usize = 0;
                    var it = dir.iterate();
                    while (it.next(io) catch |err| return t.print("iterate {t}", .{err})) |entry| {
                        // In any order
                        sum +%= std.hash.Wyhash.hash(@backingInt(entry.kind), entry.name);
                        n += 1;
                    }
                    t.print("iterate {d} {x}", .{ n, sum });
                },
                else => unreachable,
            }
        }
    }

    fn children(t: *Task, random: std.Random, dir: Io.Dir) !void {
        const io = t.io;
        var tasks: [6]Task = undefined;
        const n = random.intRangeAtMost(usize, 1, tasks.len);
        for (tasks[0..n]) |*child| child.* = .{
            .gpa = t.gpa,
            .io = io,
            .parent = dir,
            .seed = random.int(u64),
            .depth = t.depth - 1,
            .log = .init(t.gpa),
        };
        defer for (tasks[0..n]) |*child| child.log.deinit();
        if (random.boolean()) {
            var group: Io.Group = .init;
            defer group.cancel(io);
            for (tasks[0..n]) |*child| group.async(io, Task.main, .{child});
            try group.await(io);
        } else {
            var futures: [tasks.len]Io.Future(void) = undefined;
            for (tasks[0..n], futures[0..n]) |*child, *future| future.* = io.async(Task.main, .{child});
            var order: [tasks.len]usize = undefined;
            for (&order, 0..) |*o, i| o.* = i;
            random.shuffle(usize, order[0..n]);
            for (order[0..n]) |i| futures[i].await(io);
        }
        for (tasks[0..n]) |*child| t.log.writer.writeAll(child.log.written()) catch @panic("out of memory");
    }

    /// Something that never ends by itself, until it is canceled.
    fn canceled(t: *Task, random: std.Random) !void {
        const S = struct {
            const Kind = enum { event, sleep, queue, accept, receive, mutex, nested, group, select };
            fn wait(io: Io, kind: Kind) anyerror!void {
                switch (kind) {
                    .event => {
                        var event: Io.Event = .unset;
                        try event.wait(io);
                    },
                    .sleep => try io.sleep(.fromSeconds(1000), .awake),
                    .queue => {
                        var buffer: [1]u8 = undefined;
                        var q: Io.Queue(u8) = .init(&buffer);
                        _ = try q.getOne(io);
                    },
                    .accept => {
                        var server = try loopback.listen(io, .{});
                        defer server.deinit(io);
                        const stream = try server.accept(io);
                        stream.close(io);
                    },
                    .receive => {
                        const socket = try loopback.bind(io, .{ .mode = .dgram });
                        defer socket.close(io);
                        var buffer: [10]u8 = undefined;
                        _ = try socket.receive(io, &buffer);
                    },
                    .mutex => {
                        var mutex: Io.Mutex = .init;
                        mutex.lockUncancelable(io);
                        try mutex.lock(io);
                    },
                    .nested => {
                        var future = try io.concurrent(wait, .{ io, .sleep });
                        // Waiting for it is not a cancelation point of its own
                        // result: the request passes to the parent only.
                        defer if (future.cancel(io)) |_| {} else |_| {};
                        try io.sleep(.fromSeconds(1000), .awake);
                    },
                    .group => {
                        var group: Io.Group = .init;
                        defer group.cancel(io);
                        try group.concurrent(io, waitQuietly, .{io});
                        try group.await(io);
                    },
                    .select => {
                        // A protected task sees the request afterwards.
                        const old = io.swapCancelProtection(.blocked);
                        io.sleep(.fromMicroseconds(100), .awake) catch return error.NotProtected;
                        _ = io.swapCancelProtection(old);
                        try io.sleep(.fromSeconds(1000), .awake);
                    },
                }
            }
            fn waitQuietly(io: Io) void {
                io.sleep(.fromSeconds(1000), .awake) catch {};
            }
        };
        const kind = random.enumValue(S.Kind);
        const pause: ?u32 = if (random.boolean()) random.uintLessThan(u32, 300) else null;
        // If tasks are scarce, this may be one too many. That is as good.
        const scarce = "{t} Canceled";
        var future = t.io.concurrent(S.wait, .{ t.io, kind }) catch return t.print(scarce, .{kind});
        if (pause) |us| try t.io.sleep(.fromMicroseconds(us), .awake);
        if (future.cancel(t.io)) |_| t.print("{t} ended", .{kind}) else |err| switch (err) {
            error.ConcurrencyUnavailable => t.print(scarce, .{kind}),
            else => t.print("{t} {t}", .{ kind, err }),
        }
    }

    fn queue(t: *Task, random: std.Random) !void {
        const io = t.io;
        const S = struct {
            fn produce(i: Io, q: *Io.Queue(u32), from: u32, n: u32, left: *std.atomic.Value(u32)) void {
                for (from..from + n) |x| q.putOneUncancelable(i, @intCast(x)) catch unreachable;
                if (left.fetchSub(1, .acq_rel) == 1) q.close(i);
            }
            fn consume(i: Io, q: *Io.Queue(u32), sum: *std.atomic.Value(u64)) void {
                var buffer: [5]u32 = undefined;
                while (true) {
                    const n = q.getUncancelable(i, &buffer, 1) catch return;
                    for (buffer[0..n]) |x| _ = sum.fetchAdd(x, .monotonic);
                }
            }
        };
        var buffer: [16]u32 = undefined;
        var q: Io.Queue(u32) = .init(buffer[0..random.uintAtMost(usize, buffer.len)]);
        const producers = random.intRangeAtMost(u32, 1, 4);
        var left: std.atomic.Value(u32) = .init(producers);
        var sum: std.atomic.Value(u64) = .init(0);
        const n = random.uintAtMost(u32, 200);
        var consuming: Io.Group = .init;
        defer consuming.cancel(io);
        for (0..random.uintAtMost(usize, 3)) |_| consuming.concurrent(io, S.consume, .{ io, &q, &sum }) catch {};
        var producing: Io.Group = .init;
        for (0..producers) |i| {
            const arguments = .{ io, &q, @as(u32, @intCast(i)) * 1000, n, &left };
            // Not inline: nobody might consume yet.
            producing.concurrent(io, S.produce, arguments) catch {
                if (left.fetchSub(1, .acq_rel) == 1) q.close(io);
                // Tasks are scarce, and what is left out has to be counted.
                for (0..n) |k| _ = sum.fetchAdd(i * 1000 + k, .monotonic);
            };
        }
        S.consume(io, &q, &sum);
        try producing.await(io);
        try consuming.await(io);
        t.print("queue {d}", .{sum.load(.monotonic)});
    }

    fn locks(t: *Task, random: std.Random) !void {
        const io = t.io;
        const Shared = struct {
            mutex: Io.Mutex = .init,
            condition: Io.Condition = .init,
            semaphore: Io.Semaphore = .{ .permits = 2 },
            inside: std.atomic.Value(u32) = .init(0),
            crowded: std.atomic.Value(bool) = .init(false),
            count: u64 = 0,
            fn member(s: *@This(), i: Io, seed: u64) void {
                var prng: std.Random.DefaultPrng = .init(seed);
                for (0..20) |k| {
                    s.semaphore.waitUncancelable(i);
                    if (s.inside.fetchAdd(1, .acq_rel) >= 2) s.crowded.store(true, .monotonic);
                    s.mutex.lockUncancelable(i);
                    const old = s.count;
                    if (prng.random().uintLessThan(u8, 8) == 0) i.sleep(.fromMicroseconds(5), .awake) catch {};
                    s.count = old + k;
                    s.condition.signal(i);
                    s.mutex.unlock(i);
                    _ = s.inside.fetchSub(1, .acq_rel);
                    s.semaphore.post(i);
                }
            }
        };
        var s: Shared = .{};
        const n = random.intRangeAtMost(u64, 1, 5);
        var group: Io.Group = .init;
        defer group.cancel(io);
        for (0..n) |_| group.async(io, Shared.member, .{ &s, io, random.int(u64) });
        {
            try s.mutex.lock(io);
            defer s.mutex.unlock(io);
            while (s.count != n * 190) try s.condition.wait(io, &s.mutex);
        }
        try group.await(io);
        t.print("count {d}, crowded {}", .{ s.count, s.crowded.load(.monotonic) });
    }

    /// Both directions of a connection at the same time.
    fn transfer(t: *Task, random: std.Random) !void {
        const io = t.io;
        const S = struct {
            fn send(i: Io, stream: net.Stream, seed: u64, n: usize, orderly: bool) anyerror!u64 {
                var prng: std.Random.DefaultPrng = .init(seed);
                const r = prng.random();
                var hash: std.hash.Wyhash = .init(0);
                var buffer: [2000]u8 = undefined;
                var writer = stream.writer(i, buffer[0..r.uintAtMost(usize, buffer.len)]);
                var left = n;
                while (left != 0) {
                    var bytes: [5000]u8 = undefined;
                    const piece = bytes[0..@min(left, r.intRangeAtMost(usize, 1, bytes.len))];
                    r.bytes(piece);
                    hash.update(piece);
                    try writer.interface.writeAll(piece);
                    if (r.uintLessThan(u8, 4) == 0) try writer.interface.flush();
                    left -= piece.len;
                }
                try writer.interface.flush();
                if (orderly) try stream.shutdown(i, .send);
                return hash.final();
            }
            /// Until the end, or as many bytes as `expected`.
            fn receive(i: Io, stream: net.Stream, seed: u64, expected: ?usize) anyerror!u64 {
                var prng: std.Random.DefaultPrng = .init(seed);
                const r = prng.random();
                var hash: std.hash.Wyhash = .init(0);
                var buffer: [2000]u8 = undefined;
                var reader = stream.reader(i, buffer[0..r.uintAtMost(usize, buffer.len)]);
                var left = expected orelse std.math.maxInt(usize);
                while (left != 0) {
                    var bytes: [5000]u8 = undefined;
                    const n = try reader.interface.readSliceShort(bytes[0..@min(left, r.intRangeAtMost(usize, 1, bytes.len))]);
                    if (n == 0) break;
                    hash.update(bytes[0..n]);
                    left -= n;
                }
                return hash.final();
            }
            fn exchange(i: Io, stream: net.Stream, seed: u64, n: usize, expected: ?usize) anyerror![2]u64 {
                var sending = try i.concurrent(send, .{ i, stream, seed, n, expected == null });
                defer if (sending.cancel(i)) |_| {} else |_| {};
                const received = try receive(i, stream, seed +% 1, expected);
                return .{ try sending.await(i), received };
            }
        };
        if (options.max_tasks < 1000) return; // needs its tasks
        // Connections that end in order keep their ports for a minute, and many
        // programs would use up all of them. So only local ones do.
        const local = random.uintLessThan(u8, 4) != 0;
        const client: net.Stream, const accepted: net.Stream = if (local) pair: {
            var fds: [2]linux.fd_t = undefined;
            if (linux.errno(linux.socketpair(linux.AF.UNIX, linux.SOCK.STREAM | linux.SOCK.CLOEXEC, 0, &fds)) != .SUCCESS)
                return error.SocketPair;
            break :pair .{
                .{ .socket = .{ .handle = fds[0], .address = loopback } },
                .{ .socket = .{ .handle = fds[1], .address = loopback } },
            };
        } else pair: {
            var server = try loopback.listen(io, .{});
            defer server.deinit(io);
            const client = try server.socket.address.connect(io, .{ .mode = .stream });
            errdefer client.close(io);
            break :pair .{ client, try server.accept(io) };
        };
        defer client.close(io);
        defer accepted.close(io);
        if (!local) for ([_]net.Stream{ client, accepted }) |stream| {
            const linger: linux.linger = .{ .onoff = 1, .linger = 0 };
            const rc = linux.setsockopt(stream.socket.handle, linux.SOL.SOCKET, linux.SO.LINGER, @ptrCast(&linger), @sizeOf(linux.linger));
            if (linux.errno(rc) != .SUCCESS) return error.Linger;
        };
        const limit: usize = if (random.uintLessThan(u8, 5) == 0) 3_000_000 else 30_000;
        const sizes: [2]usize = .{ random.uintAtMost(usize, limit), random.uintAtMost(usize, limit) };
        const seeds: [2]u64 = .{ random.int(u64), random.int(u64) };
        var other = try io.concurrent(S.exchange, .{ io, accepted, seeds[0], sizes[0], if (local) null else sizes[1] });
        defer if (other.cancel(io)) |_| {} else |_| {};
        const a = try S.exchange(io, client, seeds[1], sizes[1], if (local) null else sizes[0]);
        const b = try other.await(io);
        t.print("sent {x}, received {x}, equal {}", .{ a[0], a[1], a[0] == b[1] and a[1] == b[0] });
    }

    /// Several pipes, of which some have something to read. Not datagrams:
    /// `Io.Threaded` of Zig 0.17.1 leaves those that it receives at once in the
    /// list of submitted operations, and trips over them.
    fn batch(t: *Task, random: std.Random) !void {
        const io = t.io;
        var pipes: [5][2]linux.fd_t = undefined;
        const n = random.intRangeAtMost(usize, 1, pipes.len);
        var open: usize = 0;
        defer for (pipes[0..open]) |pipe| for (pipe) |fd| {
            _ = linux.close(fd);
        };
        for (pipes[0..n]) |*pipe| {
            if (linux.errno(linux.pipe2(pipe, .{ .CLOEXEC = true })) != .SUCCESS) return error.Pipe;
            open += 1;
        }
        var storage: [pipes.len]Io.Operation.Storage = undefined;
        var buffers: [pipes.len][16]u8 = undefined;
        var vectors: [pipes.len][1][]u8 = undefined;
        var b: Io.Batch = .init(storage[0..n]);
        defer b.cancel(io);
        var ready: std.StaticBitSet(pipes.len) = .empty;
        for (pipes[0..n], vectors[0..n], buffers[0..n], 0..) |pipe, *vector, *buffer, i| {
            vector.* = .{buffer};
            b.addAt(@intCast(i), .{ .file_read_streaming = .{
                .file = .{ .handle = pipe[0], .flags = .{ .nonblocking = false } },
                .data = vector,
            } });
            if (random.boolean()) ready.set(i);
        }
        if (random.boolean()) b.awaitConcurrent(io, microseconds(200)) catch |err| t.print("batch {t}", .{err});
        for (pipes[0..n], 0..) |pipe, i| if (ready.isSet(i)) {
            const text = [_]u8{@intCast('a' + i)};
            if (linux.write(pipe[1], &text, 1) != 1) return error.Write;
        };
        var received: std.StaticBitSet(pipes.len) = .empty;
        while (received.count() != ready.count()) {
            try b.awaitConcurrent(io, .none);
            while (b.next()) |completion| {
                const i = completion.index;
                const len = completion.result.file_read_streaming catch |err| return t.print("batch read {t}", .{err});
                if (len != 1 or buffers[i][0] != 'a' + i) t.print("wrong contents", .{});
                received.set(i);
            }
        }
        t.print("batch {d} of {d}, expected {}", .{ received.count(), n, received.eql(ready) });
        if (ready.count() != n) t.note("batch", b.awaitConcurrent(io, microseconds(100)));
    }
};

fn microseconds(n: i64) Io.Timeout {
    return .{ .duration = .{ .raw = .fromMicroseconds(n), .clock = .awake } };
}

const loopback: net.IpAddress = .{ .ip4 = .loopback(0) };
