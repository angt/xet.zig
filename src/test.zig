//! White box imports for the package tests
//! Every module is reached through this root, so the tests exercise the real code

pub const Client = @import("http.zig").Client;
/// Bounded decoded Xorb runs shared by range readers and verified downloads
pub const Cache = @import("cache.zig");
pub const Download = @import("root.zig").Download;
pub const Manifest = @import("root.zig").Manifest;
pub const Pack = @import("pack.zig");
pub const Hash = hash.Hash;
pub const hash = @import("hash.zig");
pub const chunker = @import("chunker.zig");
pub const xorb = @import("xorb.zig");
pub const shard = @import("shard.zig");
pub const store = @import("store.zig");
pub const dedup = @import("dedup.zig");
pub const upload = @import("upload.zig");
pub const recon = @import("recon.zig");
pub const stream = @import("stream.zig");
pub const concurrent = @import("concurrent.zig");
pub const delta = @import("delta.zig");
pub const lz4 = @import("lz4.zig");

test {
    @import("std").testing.refAllDecls(@import("root.zig"));
    @import("std").testing.refAllDecls(@This());
}
