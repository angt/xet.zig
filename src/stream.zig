//! Transport requests and the reader lifecycle for Xet transfers
//! A caller supplies an `Opener` that turns a `Request` into a standard `std.Io.Reader`

const std = @import("std");
const hashing = @import("hash.zig");

/// Size of the scratch buffer used while decoding
pub const scratch_buffer_size = 4 * 1024;

/// An inclusive byte range inside one object
pub const ByteRange = struct {
    /// First byte of the range
    start: u64,
    /// Last byte of the range, inclusive
    end: u64,
};

/// Returns the number of bytes the range selects
/// Returns `error.InvalidRange` when the range is inverted or overflows
pub fn rangeLength(range: ByteRange) error{InvalidRange}!u64 {
    if (range.start > range.end) return error.InvalidRange;
    return std.math.add(u64, range.end - range.start, 1) catch error.InvalidRange;
}

/// One object read: the expected hash, a URL and an optional byte range
pub const Request = struct {
    /// Hash the bytes must produce when the opener verifies them
    hash: hashing.Hash,
    /// URL the opener should read from
    url: []const u8,
    /// Null requests the complete object
    byte_range: ?ByteRange,
};

/// Opens readers for transport requests and closes them again
pub const Opener = struct {
    const Open = *const fn (context: *anyopaque, request: Request) anyerror!*std.Io.Reader;

    /// Caller state passed to every function field
    context: *anyopaque,
    /// Opens a reader for a request
    open_fn: Open,
    /// Optional transport mode for consumers that verify the emitted bytes
    open_verified_fn: ?Open = null,
    /// Releases a reader returned by `open`
    close_fn: *const fn (context: *anyopaque, reader: *std.Io.Reader) void,
    /// Reports why a read failed, when the transport can be more specific
    read_error_fn: ?*const fn (context: *anyopaque, reader: *std.Io.Reader) ?anyerror = null,

    /// Returns the opener that checks emitted bytes, falling back to `open_fn`
    pub fn verified(self: Opener) Opener {
        var result = self;
        result.open_fn = self.open_verified_fn orelse self.open_fn;
        return result;
    }

    /// Returns a reader for `request`
    /// The caller must pass it to `close` before the opener is destroyed
    pub fn open(self: Opener, request: Request) !*std.Io.Reader {
        return self.open_fn(self.context, request);
    }

    /// Releases a reader and its transport state
    pub fn close(self: Opener, reader: *std.Io.Reader) void {
        self.close_fn(self.context, reader);
    }

    /// Returns the transport error for `reader`, or `fallback`
    pub fn readError(self: Opener, reader: *std.Io.Reader, fallback: anyerror) anyerror {
        const diagnostics = self.read_error_fn orelse return fallback;
        return diagnostics(self.context, reader) orelse fallback;
    }
};
