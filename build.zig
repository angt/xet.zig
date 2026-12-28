const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const public = b.addModule("xet", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
    });

    const is_root = if (@hasDecl(std.Build, "isRoot")) b.isRoot() else b.package.pkg_hash.len == 0;
    if (!is_root) return;

    const test_filters = b.option(
        []const []const u8,
        "test-filter",
        "Run only tests matching a filter",
    ) orelse &.{};

    const xet = b.createModule(.{
        .root_source_file = b.path("src/test.zig"),
        .target = target,
        .optimize = optimize,
    });
    const support = b.createModule(.{
        .root_source_file = b.path("tests/support.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{.{ .name = "xet", .module = xet }},
    });
    xet.addImport("test_support", support);

    const unit_tests = b.addTest(.{
        .filters = test_filters,
        .root_module = xet,
    });
    const integration_tests = b.addTest(.{
        .filters = test_filters,
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/root.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "xet", .module = xet },
                .{ .name = "test_support", .module = support },
            },
        }),
    });

    const test_step = b.step("test", "Run the test suite");
    test_step.dependOn(&b.addRunArtifact(unit_tests).step);
    test_step.dependOn(&b.addRunArtifact(integration_tests).step);

    const bench_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/tests.zig"),
            .imports = &.{.{ .name = "xet", .module = xet }},
            .target = target,
            .optimize = optimize,
        }),
    });
    test_step.dependOn(&b.addRunArtifact(bench_tests).step);

    // Keep the normal test build in debug mode and benchmark optimized code.
    const mode = if (optimize == .debug) .fast else optimize;
    const bench = b.addExecutable(.{
        .name = "xet-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/main.zig"),
            .target = target,
            .optimize = mode,
        }),
    });
    bench.root_module.addImport("xet", b.createModule(.{
        .root_source_file = b.path("src/test.zig"),
        .target = target,
        .optimize = mode,
    }));
    const run = b.addRunArtifact(bench);
    run.addPassthruArgs();
    b.step("bench", "Run verified benchmarks (pass -- --help for options)").dependOn(&run.step);

    const docs_lib = b.addLibrary(.{
        .name = "xet",
        .root_module = public,
        .linkage = .static,
    });
    const docs = b.addInstallDirectory(.{
        .source_dir = docs_lib.getEmittedDocs(),
        .install_dir = .prefix,
        .install_subdir = "docs",
    });
    b.step("docs", "Generate API documentation").dependOn(&docs.step);
}
