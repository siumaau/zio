//! `Io.Batch` on threads other than that of the runtime.
//!
//! The implementation in `Io.Threaded` calls blocking functions after a single
//! look at their readiness, which can exceed the timeout, and it corrupts its
//! lists when a datagram can be transferred at once. Here each operation runs
//! on a thread of `Io.Threaded`, and those that are not finished are canceled
//! and queued again before returning. So nothing is ever pending in between,
//! and a batch may go from here to any thread.
const std = @import("std");
const Io = std.Io;

const Runtime = @import("Runtime.zig");
const batch_lists = @import("batch.zig");
const operations = @import("operations.zig");

const Job = struct {
    index: u32,
    operation: Io.Operation,
    /// Null if it was canceled.
    result: ?Io.Operation.Result = null,
    future: Io.Future(void) = undefined,

    fn run(job: *Job, io: Io, finished: *u32) void {
        job.result = operations.operateBlocking(io, job.operation) catch |err| switch (err) {
            error.Canceled => return,
        };
        @atomicStore(u32, finished, 1, .release);
        io.futexWake(u32, finished, 1);
    }
};

pub fn wait(rt: *Runtime, batch: *Io.Batch, timeout: Io.Timeout) Io.Batch.AwaitConcurrentError!void {
    const io = rt.blocking;
    try io.checkCancel();
    if (batch.completed.head != .none or batch.submitted.head == .none) return;

    const jobs = rt.gpa.alloc(Job, batch.storage.len) catch return error.ConcurrencyUnavailable;
    defer rt.gpa.free(jobs);
    var finished: u32 = 0;
    var started: usize = 0;
    const deadline = timeout.toDeadline(io);
    const outcome: Io.Batch.AwaitConcurrentError!void = while (batch_lists.popSubmitted(batch)) |index| {
        const job = &jobs[started];
        job.* = .{ .index = index, .operation = batch.storage[index].submission.operation };
        job.future = io.concurrent(Job.run, .{ job, io, &finished }) catch |err| {
            batch_lists.pushSubmitted(batch, index, job.operation);
            break err;
        };
        started += 1;
    } else while (@atomicLoad(u32, &finished, .acquire) == 0) {
        if (deadline.toDurationFromNow(io)) |left| {
            if (left.raw.nanoseconds <= 0) break error.Timeout;
        }
        io.futexWaitTimeout(u32, &finished, 0, deadline) catch |err| break err;
    };

    for (jobs[0..started]) |*job| {
        job.future.cancel(io);
        if (job.result) |result| {
            batch_lists.pushCompleted(batch, job.index, result);
        } else {
            batch_lists.pushSubmitted(batch, job.index, job.operation);
        }
    }
    outcome catch |err| {
        // Results are not to be lost, so they go first.
        if (batch.completed.head == .none) return err;
        if (err == error.Canceled) io.recancel();
    };
}
