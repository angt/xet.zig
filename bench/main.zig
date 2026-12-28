//! One benchmark binary, including the loopback HTTP fixture.
const std = @import("std");
const builtin = @import("builtin");
const Io = std.Io;
const fixture = @import("fixture.zig");
const Suite = @import("suite.zig");
const Case = Suite.Case;
const Server = @import("server.zig");
const measure = @import("measure.zig");
const report = @import("report.zig");
const Text = []const u8;
const cases = std.enums.values(Case);

const help =
    \\zig build bench -- [groups or cases] [options]
    \\
    \\  hash  scan  codec  lz4  push  pull  cache  pack  http     default all
    \\  --list                 Show individual cases
    \\  --mib N                Random input MiB, 8..1024 in steps of 8 (64)
    \\  --jobs N               Requested concurrency, 1..16 (8)
    \\  --runs N               Measured rounds, 1..99, plus a warmup (5)
    \\  --save FILE            Save samples and medians to a new JSON file
    \\  --compare FILE         Compare against a compatible JSON baseline
    \\  --threshold PCT        Minimum change to flag, 0..100 (5)
    \\  --fail                 Exit 1 for regressions, requires 5+ runs per side
    \\  --json                 Emit only JSON on stdout
    \\
    \\zig build bench -- hash http.fast --save before.json
    \\zig build bench -- hash http.fast --compare before.json --fail
    \\
;

fn eq(a: Text, b: Text) bool {
    return std.mem.eql(u8, a, b);
}

const Options = struct {
    mib: usize = 64,
    jobs: usize = 8,
    runs: usize = 5,
    save: ?Text = null,
    compare: ?Text = null,
    threshold: f64 = 5,
    fail: bool = false,
    json: bool = false,
    selected: std.EnumSet(Case) = .empty,

    fn parse(args: []const Text) !Options {
        var o: Options = .{};
        var i: usize = 0;
        while (i < args.len) : (i += 1) {
            const arg = args[i];
            if (eq(arg, "--json")) {
                o.json = true;
            } else if (eq(arg, "--fail")) {
                o.fail = true;
            } else if (std.mem.startsWith(u8, arg, "-")) {
                i += 1;
                if (i == args.len) return error.MissingValue;
                const value = args[i];
                if (eq(arg, "--mib")) {
                    o.mib = try std.fmt.parseInt(usize, value, 10);
                } else if (eq(arg, "--jobs")) {
                    o.jobs = try std.fmt.parseInt(usize, value, 10);
                } else if (eq(arg, "--runs")) {
                    o.runs = try std.fmt.parseInt(usize, value, 10);
                } else if (eq(arg, "--save")) {
                    o.save = value;
                } else if (eq(arg, "--compare")) {
                    o.compare = value;
                } else if (eq(arg, "--threshold")) {
                    o.threshold = try std.fmt.parseFloat(f64, value);
                } else return error.UnknownOption;
            } else {
                var found = false;
                for (cases) |c| {
                    const name = @tagName(c);
                    if (eq(name, arg) or eq(c.group(), arg)) {
                        o.selected.insert(c);
                        found = true;
                    }
                }
                if (!found) return error.UnknownCase;
            }
        }
        try validSize(o.mib);
        if (o.jobs == 0 or o.jobs > 16) return error.InvalidJobs;
        if (o.runs == 0 or o.runs > report.max_runs) return error.InvalidRuns;
        if (!(o.threshold >= 0 and o.threshold <= 100)) return error.InvalidThreshold;
        if (o.fail and o.compare == null) return error.BaselineRequired;
        if (o.fail and o.runs < report.min_runs) return error.TooFewSamples;
        return o;
    }
};

fn validSize(n: usize) !void {
    if (n < 8 or n > 1024 or n % 8 != 0) return error.InvalidSize;
}

pub fn main(init: std.process.Init) !u8 {
    const a = init.arena.allocator();
    const args = (try init.minimal.args.toSlice(a))[1..];
    if (args.len == 2 and eq(args[0], "--client")) {
        try @import("client.zig").child(a, init.io, args[1]);
        return 0;
    }
    if (args.len == 2 and eq(args[0], "--serve")) {
        const n = try std.fmt.parseInt(usize, args[1], 10);
        try validSize(n);
        try Server.serve(init.io, a, n);
        return 0;
    }
    var buf: [16384]u8 = undefined;
    var stdout = Io.File.stdout().writerStreaming(init.io, &buf);
    const w = &stdout.interface;
    if (args.len == 1 and (eq(args[0], "--help") or eq(args[0], "--list"))) {
        if (eq(args[0], "--help")) {
            try w.writeAll(help);
        } else {
            for (cases) |c| try w.print("{s:<18}{s}\n", .{ @tagName(c), c.description() });
        }
        try w.flush();
        return 0;
    }
    const o = Options.parse(args) catch |err| {
        std.debug.print("{s}\n{s}", .{ @errorName(err), help });
        return 2;
    };
    return run(a, init.io, w, o) catch |err| {
        std.debug.print("Benchmark failed ({s})\n", .{@errorName(err)});
        return 2;
    };
}

fn run(a: std.mem.Allocator, base: Io, w: *Io.Writer, o: Options) !u8 {
    const cwd = Io.Dir.cwd();
    if (o.save) |path| {
        if (cwd.access(base, path, .{})) {
            std.debug.print("Choose a new path. {s} already exists.\n", .{path});
            return error.PathAlreadyExists;
        } else |err| if (err != error.FileNotFound) return err;
    }
    const before = if (o.compare) |path| blk: {
        const bytes = try cwd.readFileAlloc(base, path, a, .limited(16 << 20));
        const old = try std.json.parseFromSliceLeaky(report.Run, a, bytes, .{});
        if (o.fail and old.runs < report.min_runs) return error.TooFewBaselineSamples;
        break :blk old;
    } else null;

    var nonce: u64 = undefined;
    base.random(@ptrCast(&nonce));
    const name = "xet-bench-".* ++ std.fmt.hex(nonce);
    try cwd.createDir(base, &name, .default_dir);
    defer cwd.deleteTree(base, &name) catch |err| {
        std.debug.print("Cleanup failed for {s} ({s})\n", .{ name, @errorName(err) });
    };
    const dir = try cwd.openDir(base, &name, .{});
    defer dir.close(base);
    var suite = try Suite.init(a, measure.instrument(base), dir, o.jobs, o.mib);
    defer suite.deinit();
    const id = @import("xet").hash.toHex(suite.input.id);
    const features = std.fmt.hex(std.hash.Wyhash.hash(0, std.mem.asBytes(&builtin.cpu.features)));
    const subset = o.selected.count() != 0;
    const selected = if (subset) o.selected else std.EnumSet(Case).full;
    var data: report.Run = .{
        .config = .{
            .schema = 2,
            .zig = builtin.zig_version_string,
            .os = @tagName(builtin.os.tag),
            .arch = @tagName(builtin.cpu.arch),
            .cpu = builtin.cpu.model.name,
            .features = &features,
            .mode = @tagName(builtin.mode),
            .lanes = std.simd.suggestVectorLength(u32) orelse 1,
            .page = std.heap.pageSize(),
            .cpus = std.Thread.getCpuCount() catch 0,
            .size_mib = o.mib,
            .jobs = o.jobs,
            .seed = fixture.seed,
            .pace_mib_s = Server.rate / fixture.MiB,
            .file_id = &id,
            .chunks = suite.input.chunks.len,
        },
        .runs = o.runs,
        .threshold_pct = o.threshold,
        .rows = try a.alloc(report.Row, selected.count()),
    };
    const order = try a.alloc(Case, data.rows.len);
    var iter = selected.iterator();
    for (data.rows, order) |*row, *c| {
        c.* = iter.next().?;
        row.* = .{
            .name = @tagName(c.*),
            .bytes = c.bytes(suite.input.bytes.len),
            .source_hash = @import("codec.zig").sourceHash(c.*),
            .samples = try a.alloc(measure.Sample, o.runs),
        };
    }
    if (before) |old| try data.validate(old, subset);

    // Every case gets a full warmup. Reverse adjacent rounds to alternate
    // the order of the controls, particularly the two single-thread hashes.
    for (0..o.runs + 1) |round| {
        for (0..order.len) |i| {
            const idx = if (round % 2 == 0) order.len - i - 1 else i;
            const sample = suite.run(order[idx]) catch |err| {
                std.debug.print("{s} round {d}\n", .{ data.rows[idx].name, round });
                return err;
            };
            if (round != 0) data.rows[idx].samples[round - 1] = sample;
        }
    }
    try data.summarize(before);
    data.next = try report.suggest(a, data);
    if (o.json or o.save != null) {
        const json = try std.json.Stringify.valueAlloc(a, data, .{ .whitespace = .indent_2 });
        if (o.save) |path| {
            var out = try cwd.createFileAtomic(base, path, .{});
            defer out.deinit(base);
            try out.file.writeStreamingAll(base, json);
            try out.link(base);
        }
        if (o.json) try w.print("{s}\n", .{json});
    }
    if (!o.json) {
        try report.render(a, w, data);
        if (o.save) |path| try w.print("Saved  {s}\n", .{path});
    }
    try w.flush();
    return if (o.fail and data.regressions > 0) 1 else 0;
}
