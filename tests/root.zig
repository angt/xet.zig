//! Integration tests using the test entry point in `src/test.zig`.

test {
    _ = @import("cache.zig");
    _ = @import("dedup.zig");
    _ = @import("download.zig");
    _ = @import("publisher.zig");
    _ = @import("shard.zig");
    _ = @import("transfer.zig");
    _ = @import("upload.zig");
}
