//! Tables of functions that pass every call of an `Io` on.
const std = @import("std");
const Io = std.Io;

/// `Hook.call(name, args)` receives the name of the slot and a tuple of its
/// arguments, and returns the result of the slot.
pub fn table(comptime Hook: type) Io.VTable {
    @setEvalBranchQuota(100_000);
    var v: Io.VTable = undefined;
    for (@typeInfo(Io.VTable).@"struct".field_names) |name| @field(v, name) = slot(Hook, name);
    return v;
}

pub fn Result(comptime name: []const u8) type {
    return Function(name).return_type.?;
}

fn Function(comptime name: []const u8) std.lang.Type.Fn {
    return @typeInfo(@typeInfo(@FieldType(Io.VTable, name)).pointer.child).@"fn";
}

fn slot(comptime Hook: type, comptime name: []const u8) @FieldType(Io.VTable, name) {
    const R = Result(name);
    const P = Function(name).param_types;
    return switch (P.len) {
        1 => &struct {
            fn f(a: P[0].?) R {
                return Hook.call(name, .{a});
            }
        }.f,
        2 => &struct {
            fn f(a: P[0].?, b: P[1].?) R {
                return Hook.call(name, .{ a, b });
            }
        }.f,
        3 => &struct {
            fn f(a: P[0].?, b: P[1].?, c: P[2].?) R {
                return Hook.call(name, .{ a, b, c });
            }
        }.f,
        4 => &struct {
            fn f(a: P[0].?, b: P[1].?, c: P[2].?, d: P[3].?) R {
                return Hook.call(name, .{ a, b, c, d });
            }
        }.f,
        5 => &struct {
            fn f(a: P[0].?, b: P[1].?, c: P[2].?, d: P[3].?, e: P[4].?) R {
                return Hook.call(name, .{ a, b, c, d, e });
            }
        }.f,
        6 => &struct {
            fn f(a: P[0].?, b: P[1].?, c: P[2].?, d: P[3].?, e: P[4].?, g: P[5].?) R {
                return Hook.call(name, .{ a, b, c, d, e, g });
            }
        }.f,
        else => @compileError("add a case for this number of parameters"),
    };
}
