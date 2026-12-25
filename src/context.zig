//! Switching between stacks.
//!
//! `Io.fiber` of Zig 0.17.1 relies on lists of clobbered registers that are
//! incomplete: x18 and x30 on aarch64, and vector registers on x86_64 without
//! AVX-512, may keep values of one fiber while another one runs. This is a
//! function with the C calling convention instead. The compiler saves what
//! such a function may change, and it saves the rest itself.
const std = @import("std");
const builtin = @import("builtin");

/// Of a suspended fiber. Everything else is on its stack.
pub const Context = extern struct {
    sp: usize,

    /// Starts `run(argument)` at the first switch. `top` is the upper end of the
    /// stack.
    pub fn init(
        top: *align(16) anyopaque,
        run: *const fn (argument: *anyopaque) callconv(.c) noreturn,
        argument: *anyopaque,
    ) Context {
        const words: [*]usize = @ptrFromInt(@intFromPtr(top) - slots.len * @sizeOf(usize));
        @memset(words[0..slots.len], 0);
        words[slots.argument] = @intFromPtr(argument);
        words[slots.run] = @intFromPtr(run);
        words[slots.pc] = @intFromPtr(&entry);
        return .{ .sp = @intFromPtr(words) };
    }

    /// Returns when something switches to `old`.
    pub inline fn switchTo(old: *Context, new: *const Context) void {
        const function: *const fn (*Context, *const Context) callconv(.c) void = @ptrCast(&switchStacks);
        function(old, new);
    }
};

/// What `switchStacks` stores, from the lowest address. For x86_64, the word
/// after `pc` stands for the return address of `run`: null ends stack traces.
const slots: struct { len: usize, run: usize, argument: usize, pc: usize } = switch (builtin.cpu.arch) {
    // r15, r14, r13, r12, rbx, rbp, rip, null
    .x86_64 => .{ .len = 8, .run = 3, .argument = 4, .pc = 6 },
    // x19 to x28, fp, lr, d8 to d15
    .aarch64 => .{ .len = 20, .run = 0, .argument = 1, .pc = 11 },
    else => |arch| @compileError("unsupported architecture: " ++ @tagName(arch)),
};

fn switchStacks() callconv(.naked) void {
    switch (builtin.cpu.arch) {
        .x86_64 => asm volatile (
            \\ pushq %%rbp
            \\ pushq %%rbx
            \\ pushq %%r12
            \\ pushq %%r13
            \\ pushq %%r14
            \\ pushq %%r15
            \\ movq %%rsp, (%%rdi)
            \\ movq (%%rsi), %%rsp
            \\ popq %%r15
            \\ popq %%r14
            \\ popq %%r13
            \\ popq %%r12
            \\ popq %%rbx
            \\ popq %%rbp
            \\ popq %%rcx
            \\ jmpq *%%rcx
            ::: .{ .memory = true }),
        .aarch64 => asm volatile (
            \\ sub sp, sp, #160
            \\ stp x19, x20, [sp, #0]
            \\ stp x21, x22, [sp, #16]
            \\ stp x23, x24, [sp, #32]
            \\ stp x25, x26, [sp, #48]
            \\ stp x27, x28, [sp, #64]
            \\ stp x29, x30, [sp, #80]
            \\ stp d8, d9, [sp, #96]
            \\ stp d10, d11, [sp, #112]
            \\ stp d12, d13, [sp, #128]
            \\ stp d14, d15, [sp, #144]
            \\ mov x9, sp
            \\ str x9, [x0]
            \\ ldr x9, [x1]
            \\ mov sp, x9
            \\ ldp x19, x20, [sp, #0]
            \\ ldp x21, x22, [sp, #16]
            \\ ldp x23, x24, [sp, #32]
            \\ ldp x25, x26, [sp, #48]
            \\ ldp x27, x28, [sp, #64]
            \\ ldp x29, x30, [sp, #80]
            \\ ldp d8, d9, [sp, #96]
            \\ ldp d10, d11, [sp, #112]
            \\ ldp d12, d13, [sp, #128]
            \\ ldp d14, d15, [sp, #144]
            \\ add sp, sp, #160
            \\ ret
            ::: .{ .memory = true }),
        else => comptime unreachable,
    }
}

/// Moves what `init` stored in registers that survive a switch to where a
/// function expects its argument.
fn entry() callconv(.naked) void {
    switch (builtin.cpu.arch) {
        .x86_64 => asm volatile (
            \\ movq %%rbx, %%rdi
            \\ jmpq *%%r12
        ),
        .aarch64 => asm volatile (
            \\ mov x0, x20
            \\ mov x30, xzr
            \\ br x19
        ),
        else => comptime unreachable,
    }
}

test Context {
    const S = struct {
        var main: Context = undefined;
        var other: Context = undefined;
        var stack: [256 * 1024]u8 align(16) = undefined;

        fn run(argument: *anyopaque) callconv(.c) noreturn {
            const count: *usize = @ptrCast(@alignCast(argument));
            while (true) {
                count.* += 1;
                clobber();
                other.switchTo(&main);
            }
        }

        /// Changes the registers that a function need not preserve.
        fn clobber() void {
            switch (builtin.cpu.arch) {
                .x86_64 => asm volatile (
                    \\ xorps %%xmm0, %%xmm0
                    \\ xorps %%xmm7, %%xmm7
                    \\ xorps %%xmm15, %%xmm15
                    ::: .{ .xmm0 = true, .xmm7 = true, .xmm15 = true }),
                .aarch64 => asm volatile (
                    \\ mov x17, xzr
                    \\ mov x18, xzr
                    ::: .{ .x17 = true, .x18 = true }),
                else => comptime unreachable,
            }
        }

        /// More values than there are registers.
        noinline fn integers(p: *const [32]u64) u64 {
            var v: [32]u64 = undefined;
            inline for (&v, p, 0..) |*x, y, i| x.* = y *% (2 * i + 3);
            main.switchTo(&other);
            var sum: u64 = 0;
            inline for (v, 0..) |x, i| sum = sum *% 31 +% (x ^ i);
            return sum;
        }

        noinline fn floats(p: *const [32]f64) f64 {
            var v: [32]f64 = undefined;
            inline for (&v, p, 0..) |*x, y, i| x.* = y * @as(f64, @floatFromInt(2 * i + 3));
            main.switchTo(&other);
            var sum: f64 = 0;
            inline for (v, 0..) |x, i| sum = sum * 1.5 + (x - @as(f64, @floatFromInt(i)));
            return sum;
        }
    };
    var count: usize = 0;
    const top: *align(16) anyopaque = @ptrFromInt(@intFromPtr(&S.stack) + S.stack.len);
    S.other = .init(top, S.run, &count);

    var integers: [32]u64 = undefined;
    var floats: [32]f64 = undefined;
    for (&integers, &floats, 1..) |*i, *f, n| {
        i.* = n *% 0x9e3779b97f4a7c15;
        f.* = @floatFromInt(n);
    }
    var integer_sum: u64 = 0;
    var float_sum: f64 = 0;
    for (integers, floats, 0..) |i, f, n| {
        integer_sum = integer_sum *% 31 +% (i *% (2 * n + 3) ^ n);
        float_sum = float_sum * 1.5 + (f * @as(f64, @floatFromInt(2 * n + 3)) - @as(f64, @floatFromInt(n)));
    }
    for (1..100) |n| {
        try std.testing.expectEqual(integer_sum, S.integers(&integers));
        try std.testing.expectEqual(float_sum, S.floats(&floats));
        try std.testing.expectEqual(2 * n, count);
    }
}
