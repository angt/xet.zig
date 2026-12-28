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

    const bench = b.addExecutable(.{
        .name = "snapshot-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/snapshot.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "xet", .module = public }},
        }),
    });
    const run = b.addRunArtifact(bench);
    run.addPassthruArgs();
    b.step("bench", "Measure offline directory snapshot ingestion").dependOn(&run.step);

    const hash_bench = b.addExecutable(.{
        .name = "hash-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/hash.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "xet", .module = xet }},
        }),
    });
    const hash = b.addRunArtifact(hash_bench);
    b.step("bench-hash", "Compare Xet data hashing with std.crypto.hash.Blake3").dependOn(&hash.step);

    const read_bench = b.addExecutable(.{
        .name = "read-bench",
        .root_module = b.createModule(.{
            .root_source_file = b.path("bench/read.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{.{ .name = "xet", .module = xet }},
        }),
    });
    const read = b.addRunArtifact(read_bench);
    read.addPassthruArgs();
    b.step("bench-read", "Measure copy and vectored reads with the selected Io backend").dependOn(&read.step);

    const cache_supported = switch (target.result.os.tag) {
        .linux, .macos, .windows, .freebsd => true,
        else => false,
    };
    const python = b.option([]const u8, "python", "Python interpreter for checkpoint benchmarks") orelse
        if (@import("builtin").os.tag == .windows) "python" else "python3";
    const checkpoint_client = b.addLibrary(.{
        .name = "checkpoint_client",
        .linkage = .dynamic,
        .root_module = b.createModule(.{
            .root_source_file = b.path(if (cache_supported) "bench/checkpoint/cache_client.zig" else "bench/checkpoint/client.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{.{ .name = "xet", .module = public }},
        }),
    });
    const checkpoint = b.addSystemCommand(&.{python});
    checkpoint.addFileArg(b.path("bench/checkpoint/bench.py"));
    checkpoint.addArg("--lib");
    checkpoint.addFileArg(checkpoint_client.getEmittedBin());
    checkpoint.addPassthruArgs();
    b.step("bench-checkpoint", "Compare checkpoint reads with xet-core").dependOn(&checkpoint.step);

    if (cache_supported) {
        const cache_bench = b.addSystemCommand(&.{python});
        cache_bench.addFileArg(b.path("bench/checkpoint/cache_bench.py"));
        cache_bench.addArg("--lib");
        cache_bench.addFileArg(checkpoint_client.getEmittedBin());
        cache_bench.addPassthruArgs();
        b.step("bench-cache", "Compare loose and packed checkpoint mappings").dependOn(&cache_bench.step);
    }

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
