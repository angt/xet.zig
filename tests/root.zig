//! Integration tests for the public `xet` module

test {
    _ = @import("cache.zig");
    _ = @import("dedup.zig");
    _ = @import("download.zig");
    _ = @import("publisher.zig");
    _ = @import("shard.zig");
    _ = @import("transfer.zig");
    _ = @import("upload.zig");
}
