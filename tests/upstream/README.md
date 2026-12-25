# Upstream tests

Unmodified copies from the Zig source repository, tag `0.17.1`, commit
`be248cc1fdc3cc654f9ec8ba68514bcb93b204fe`:

| File | Origin |
|---|---|
| `Io_test.zig` | `lib/std/Io/test.zig` |
| `Io_net_test.zig` | `lib/std/Io/net/test.zig` |

They are licensed under the MIT license in `LICENSE`. Release archives of Zig
contain empty files in their place, so they have to come from the repository
at <https://codeberg.org/ziglang/zig>.

Do not edit them. `tools/adapt.zig` rewrites them during the build to use the
`Io` under test. `zig build test-upstream` checks `SHA256SUMS` first.
