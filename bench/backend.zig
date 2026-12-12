//! Keep the selected runtime alive at a stable address for the entire benchmark.

const std = @import("std");
const Io = std.Io;
const Backend = @This();
const linux = @import("builtin").os.tag == .linux;

runtime: Io.Evented = undefined,
active: bool = false,

pub fn init(b: *Backend, process: std.process.Init, evented: bool) !Io {
    if (!evented) return process.io;
    if (!linux or Io.Evented == void) return error.UnsupportedPlatform;
    if (!@hasField(Io.Operation, "net_accept")) return error.EventedRequiresNewerZig;
    try b.runtime.init(process.gpa, .{ .environ = process.minimal.environ });
    b.active = true;
    return b.runtime.io();
}

pub fn deinit(b: *Backend) void {
    if (linux and Io.Evented != void and @hasField(Io.Operation, "net_accept")) {
        if (b.active) b.runtime.deinit();
    }
}
