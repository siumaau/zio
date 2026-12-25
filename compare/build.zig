//! Runs the upstream std.Io tests and a few benchmarks on several runtimes.
//! A package of its own, so that the runtime itself has no dependencies.
const std = @import("std");

const Backend = enum { zio, threaded, lalinsky, reactor };

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const backend = b.option(Backend, "backend", "The runtime") orelse .zio;
    const single = b.option(bool, "single", "One scheduler thread instead of the usual number") orelse false;

    const zio = b.dependency("zio", .{ .target = target, .optimize = optimize });
    const options = b.addOptions();
    options.addOption(Backend, "backend", backend);
    options.addOption(bool, "single", single);
    const module = b.createModule(.{
        .root_source_file = b.path("backend.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "zio", .module = zio.module("zio") },
            .{ .name = "forward", .module = b.createModule(.{ .root_source_file = zio.path("tests/forward.zig") }) },
        },
    });
    module.addOptions("options", options);
    switch (backend) {
        .zio, .threaded => {},
        .lalinsky => module.addImport("runtime", b.dependency("lalinsky_zio", .{
            .target = target,
            .optimize = optimize,
        }).module("zio")),
        .reactor => module.addImport("runtime", b.dependency("reactor", .{
            .target = target,
            .optimize = optimize,
        }).module("reactor")),
    }

    const files = b.addWriteFiles();
    for ([_][]const u8{ "Io_test.zig", "Io_net_test.zig" }) |name| {
        const adapt = b.addExecutable(.{
            .name = "adapt",
            .root_module = b.createModule(.{
                .root_source_file = zio.path("tools/adapt.zig"),
                .target = b.graph.host,
            }),
        });
        const run = b.addRunArtifact(adapt);
        run.addFileArg(zio.path("tests/upstream/SHA256SUMS"));
        run.addFileArg(zio.path(b.pathJoin(&.{ "tests/upstream", name })));
        _ = files.addCopyFile(run.addOutputFileArg(name), name);
    }
    const tests = b.addTest(.{
        .name = b.fmt("upstream-{t}", .{backend}),
        .root_module = b.createModule(.{
            .root_source_file = files.addCopyFile(zio.path("tests/upstream.zig"), "upstream.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "backend", .module = module }},
        }),
        .test_runner = .{ .path = zio.path("tests/runner.zig"), .mode = .simple },
    });
    const run_tests = b.addRunArtifact(tests);
    run_tests.has_side_effects = true;
    run_tests.addPrefixedFileArg("--manifest=", zio.path("tests/upstream.manifest"));
    run_tests.addPassthruArgs();
    b.step("test", "Run the upstream std.Io tests").dependOn(&run_tests.step);

    const bench = b.addExecutable(.{
        .name = "bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "backend", .module = module }},
        }),
    });
    const run_bench = b.addRunArtifact(bench);
    run_bench.has_side_effects = true;
    run_bench.addPassthruArgs();
    b.step("bench", "Run the benchmarks").dependOn(&run_bench.step);
}
