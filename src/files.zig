//! File calls that `Io.Threaded` does not implement.
const std = @import("std");
const Io = std.Io;
const Dir = Io.Dir;
const linux = std.os.linux;
const unexpectedErrno = std.posix.unexpectedErrno;
const errnoBug = Io.Threaded.errnoBug;

const Runtime = @import("Runtime.zig");
const offload = @import("offload.zig");

pub fn dirSetFileOwner(
    userdata: ?*anyopaque,
    dir: Dir,
    sub_path: []const u8,
    owner: ?Io.File.Uid,
    group: ?Io.File.Gid,
    options: Dir.SetFileOwnerOptions,
) Dir.SetFileOwnerError!void {
    const rt: *Runtime = .from(userdata);
    try rt.io().checkCancel();
    const args = .{ dir, sub_path, owner, group, options };
    if (!rt.isOwner()) return @call(.auto, setFileOwner, args);
    return offload.run(rt, Dir.SetFileOwnerError!void, &setFileOwner, args);
}

fn setFileOwner(
    dir: Dir,
    sub_path: []const u8,
    owner: ?Io.File.Uid,
    group: ?Io.File.Gid,
    options: Dir.SetFileOwnerOptions,
) Dir.SetFileOwnerError!void {
    const path = try std.posix.toPosixPath(sub_path);
    const unchanged = std.math.maxInt(u32);
    const rc = linux.fchownat(
        dir.handle,
        &path,
        owner orelse unchanged,
        group orelse unchanged,
        if (options.follow_symlinks) 0 else linux.AT.SYMLINK_NOFOLLOW,
    );
    return switch (linux.errno(rc)) {
        .SUCCESS => {},
        .ACCES => error.AccessDenied,
        .IO => error.InputOutput,
        .LOOP => error.SymLinkLoop,
        .NAMETOOLONG => error.NameTooLong,
        .NOENT, .NOTDIR => error.FileNotFound,
        .NOMEM => error.SystemResources,
        // The latter is for users that do not exist in this user namespace.
        .PERM, .INVAL => error.PermissionDenied,
        .ROFS => error.ReadOnlyFileSystem,
        .BADF, .FAULT => |e| errnoBug(e),
        else => |e| unexpectedErrno(e),
    };
}
