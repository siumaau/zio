const std = @import("std");

const Backend = enum {
    zio,
    /// `std.Io.Threaded`, the reference.
    threaded,
    /// `std.Io.Threaded` behind a table of our own, to test the tests.
    forwarding,
    /// The same without concurrency. Must fail the manifest.
    no_concurrency,
};

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const backend = b.option(Backend, "backend", "The Io to run test-upstream and test-own on") orelse .zio;
    const ring_entries = b.option(u16, "ring-entries", "Submission queue size in tests") orelse 256;
    const workers = b.option(u16, "workers", "Number of threads that run tasks in tests") orelse 1;
    const placement = b.option(Placement, "placement", "Where tasks start in tests with several workers") orelse .scattered;
    const verbose = b.option(bool, "verbose", "Print details in tests") orelse false;

    const libc: ?bool = if (b.option(bool, "libc", "Link the tests with libc") orelse false) true else null;

    const zio = b.addModule("zio", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
    });

    const suite: Suite = .{
        .b = b,
        .zio = zio,
        .target = target,
        .optimize = optimize,
        .ring_entries = ring_entries,
        .workers = workers,
        .placement = placement,
        .verbose = verbose,
        .libc = libc,
    };

    const test_step = b.step("test", "Run all tests");

    const unit = b.addRunArtifact(b.addTest(.{ .name = "unit", .root_module = zio }));
    b.step("test-unit", "Run the tests in src").dependOn(&unit.step);
    test_step.dependOn(&unit.step);

    const upstream = suite.upstream(backend, "tests/upstream.manifest");
    upstream.addPassthruArgs();
    b.step("test-upstream", "Run the upstream std.Io tests").dependOn(&upstream.step);
    test_step.dependOn(&upstream.step);

    const own = suite.run("own", backend, b.path("tests/own.zig"));
    if (workers != 1) own.addPrefixedFileArg("--exceptions=", b.path("tests/parallel.manifest"));
    own.addPassthruArgs();
    b.step("test-own", "Run the tests of this project").dependOn(&own.step);
    test_step.dependOn(&own.step);

    var examples: [2]*std.Build.Step.Compile = undefined;
    for (&examples, [_][]const u8{ "echo", "http" }, [_][]const u8{ "example", "example-http" }) |*example, name, step| {
        example.* = b.addExecutable(.{
            .name = b.fmt("example-{s}", .{name}),
            .root_module = b.createModule(.{
                .root_source_file = b.path(b.fmt("examples/{s}.zig", .{name})),
                .target = target,
                .optimize = optimize,
                .link_libc = libc,
                .imports = &.{.{ .name = "zio", .module = zio }},
            }),
        });
        const run_example = b.addRunArtifact(example.*);
        run_example.addPassthruArgs();
        b.step(step, b.fmt("Run the {s} server", .{name})).dependOn(&run_example.step);
        test_step.dependOn(&example.*.step);
    }

    const example_test = b.addExecutable(.{
        .name = "example",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/example.zig"),
            .target = target,
            .optimize = optimize,
        }),
    });
    const run_example_test = b.addRunArtifact(example_test);
    run_example_test.addArtifactArg(examples[1]);
    run_example_test.has_side_effects = true;
    b.step("test-example", "Test the HTTP example").dependOn(&run_example_test.step);
    test_step.dependOn(&run_example_test.step);

    const slots = b.addExecutable(.{
        .name = "slots",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tools/slots.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "zio", .module = zio }},
        }),
    });
    const write_slots = b.addRunArtifact(slots);
    write_slots.addArgs(&.{ "--write", "docs/SLOTS.md" });
    write_slots.has_side_effects = true;
    b.step("slots", "Update docs/SLOTS.md").dependOn(&write_slots.step);
    const check_slots = b.addRunArtifact(slots);
    check_slots.addArg("--check");
    check_slots.addFileArg(b.path("docs/SLOTS.md"));
    test_step.dependOn(&check_slots.step);

    const fmt = b.addFmt(.{
        .paths = &.{
            b.path("build.zig"), b.path("compare"), b.path("examples"), b.path("src"), b.path("tests"), b.path("tools"),
        },
        .exclude_paths = &.{b.path("tests/upstream")},
        .check = true,
    });
    test_step.dependOn(&fmt.step);

    const fatal = suite.run("fatal", .zio, b.path("tests/fatal.zig"));
    fatal.addPrefixedFileArg("--manifest=", b.path("tests/fatal.manifest"));
    b.step("test-fatal", "Check that mistakes are caught").dependOn(&fatal.step);
    test_step.dependOn(&fatal.step);

    const lifecycle = b.addExecutable(.{
        .name = "lifecycle",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/lifecycle.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = libc,
            .imports = &.{.{ .name = "zio", .module = zio }},
        }),
    });
    const lifecycle_step = b.step("test-lifecycle", "Race completions, cancel requests and deadlines");
    const entries = b.option(u16, "entries", "Submission queue size of test-lifecycle") orelse 8;
    const iterations = b.option(u32, "iterations", "Iterations of test-lifecycle") orelse 20_000;
    const seed = b.option(u64, "seed", "Seed of test-lifecycle") orelse 42;
    const run_lifecycle = b.addRunArtifact(lifecycle);
    run_lifecycle.addArgs(&.{ b.fmt("{d}", .{entries}), b.fmt("{d}", .{iterations}), b.fmt("{d}", .{seed}) });
    run_lifecycle.has_side_effects = true;
    lifecycle_step.dependOn(&run_lifecycle.step);
    test_step.dependOn(lifecycle_step);

    const soak = b.addExecutable(.{
        .name = "soak",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/soak.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = libc,
            .imports = &.{.{ .name = "zio", .module = zio }},
        }),
    });
    const run_soak = b.addRunArtifact(soak);
    run_soak.addPassthruArgs();
    run_soak.has_side_effects = true;
    b.step("soak", "Run an HTTP service with good and bad clients").dependOn(&run_soak.step);

    const random = b.addExecutable(.{
        .name = "random",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/random.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = libc,
            .imports = &.{.{ .name = "zio", .module = zio }},
        }),
    });
    const run_random = b.addRunArtifact(random);
    run_random.addArg(b.fmt("--workers={d}", .{workers}));
    run_random.addPassthruArgs();
    run_random.has_side_effects = true;
    b.step("test-random", "Compare random programs with Io.Threaded").dependOn(&run_random.step);
    test_step.dependOn(&run_random.step);

    const https = b.addExecutable(.{
        .name = "https",
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/https.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = libc,
            .imports = &.{.{ .name = "zio", .module = zio }},
        }),
    });
    const run_https = b.addRunArtifact(https);
    run_https.has_side_effects = true;
    b.step("test-https", "Test requests over TLS. Needs the openssl command.").dependOn(&run_https.step);

    // To run them elsewhere. See tools/kernel.sh.
    const install_step = b.step("install-tests", "Install the test programs without running them");
    for ([_]*std.Build.Step.Compile{ soak, random, lifecycle, own.producer.?, upstream.producer.? }) |program|
        install_step.dependOn(&b.addInstallArtifact(program, .{}).step);

    // The harness has to work on known ground, and to notice trouble.
    const harness_step = b.step("test-harness", "Test the test harness");
    harness_step.dependOn(&suite.upstream(.threaded, "tests/upstream.manifest").step);
    harness_step.dependOn(&suite.upstream(.forwarding, "tests/upstream.manifest").step);
    const negative = suite.run("negative", .forwarding, b.path("tests/negative.zig"));
    negative.addPrefixedFileArg("--manifest=", b.path("tests/negative.manifest"));
    negative.addArg("--timeout=2");
    harness_step.dependOn(&negative.step);
    // Tests skip or fail without concurrency. The usual manifest has to reject
    // that, and one that lists exactly these outcomes to accept it.
    const mismatch = suite.upstream(.no_concurrency, "tests/upstream.manifest");
    mismatch.expectExitCode(1);
    harness_step.dependOn(&mismatch.step);
    const match = suite.upstream(.no_concurrency, "tests/no_concurrency.manifest");
    harness_step.dependOn(&match.step);
    test_step.dependOn(harness_step);
}

const Suite = struct {
    b: *std.Build,
    zio: *std.Build.Module,
    target: std.Build.ResolvedTarget,
    optimize: std.lang.Optimize,
    ring_entries: u16,
    workers: u16,
    placement: Placement,
    verbose: bool,
    libc: ?bool,

    fn upstream(s: Suite, backend: Backend, manifest: []const u8) *std.Build.Step.Run {
        const b = s.b;
        const adapt = b.addExecutable(.{
            .name = "adapt",
            .root_module = b.createModule(.{
                .root_source_file = b.path("tools/adapt.zig"),
                .target = b.graph.host,
            }),
        });
        const files = b.addWriteFiles();
        for ([_][]const u8{ "Io_test.zig", "Io_net_test.zig" }) |name| {
            const run_adapt = b.addRunArtifact(adapt);
            run_adapt.addFileArg(b.path("tests/upstream/SHA256SUMS"));
            run_adapt.addFileArg(b.path(b.pathJoin(&.{ "tests/upstream", name })));
            _ = files.addCopyFile(run_adapt.addOutputFileArg(name), name);
        }
        const root = files.addCopyFile(b.path("tests/upstream.zig"), "upstream.zig");
        const r = s.run("upstream", backend, root);
        r.addPrefixedFileArg("--manifest=", b.path(manifest));
        return r;
    }

    fn run(s: Suite, name: []const u8, backend: Backend, root: std.Build.LazyPath) *std.Build.Step.Run {
        const b = s.b;
        const options = b.addOptions();
        options.addOption(Backend, "backend", backend);
        options.addOption(u16, "ring_entries", s.ring_entries);
        options.addOption(u16, "workers", s.workers);
        options.addOption([]const u8, "placement", @tagName(s.placement));
        options.addOption(bool, "verbose", s.verbose);
        const backend_module = b.createModule(.{
            .root_source_file = b.path("tests/backend.zig"),
            .target = s.target,
            .optimize = s.optimize,
            .imports = &.{.{ .name = "zio", .module = s.zio }},
        });
        backend_module.addOptions("options", options);
        const tests = b.addTest(.{
            .name = b.fmt("{s}-{t}", .{ name, backend }),
            .root_module = b.createModule(.{
                .root_source_file = root,
                .target = s.target,
                .optimize = s.optimize,
                .link_libc = s.libc,
                .imports = &.{
                    .{ .name = "backend", .module = backend_module },
                    .{ .name = "zio", .module = s.zio },
                },
            }),
            .test_runner = .{ .path = b.path("tests/runner.zig"), .mode = .simple },
        });
        const r = b.addRunArtifact(tests);
        // Outcomes depend on the system, not only on the files.
        r.has_side_effects = true;
        return r;
    }
};

/// `Runtime.Options.Placement`
const Placement = enum { balanced, scattered };
