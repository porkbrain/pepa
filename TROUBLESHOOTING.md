# Troubleshooting

Traps of running a `pepa` service.
Each entry names a symptom, its cause, the fix and where it lives in code.
Add one when an external quirk takes real digging; test-writing traps belong beside the test helper or crate `README.md` they concern.

## `systemd` kills a stopped service with `SIGKILL` immediately after a handoff

- **Symptom:** after any handoff, `systemctl stop` sends `SIGKILL` less than a millisecond after `SIGTERM`, inside `TimeoutStopSec`, and the unit fails with `signal`.
- **Cause:** the successor sends `MAINPID=` while it is not yet `systemd`'s direct child (`systemd` logs `"Supervising process … which is not our child"`), marking that main process alien for good.
  On stop, `systemd` waits only for a non-alien main process or for another process in the cgroup.
- **Fix:** give the unit an `ExecStop=` that sends `SIGTERM` to `$MAINPID` and waits for it to exit.
- **In code:** the unit snippet in `examples/counter/src/main.rs`.

## `HTTP/2` `HEAD` answers fail with a protocol error

- **Symptom:** a `HEAD` request answered with a non-empty body fails in the client with a framing error over `HTTP/2`, while succeeding over `HTTP/1.1`.
- **Cause:** `hyper` drops the body of a `HEAD` response over `HTTP/1.1`, but over `HTTP/2` writes it as `DATA` frames, which RFC 9113 forbids.
- **Fix:** `pepa-server` records `Content-Length` from the body's exact byte length and clears the payload on every `HEAD` response; any custom `hyper` server must do the same.
- **In code:** `without_body` in `crates/server/src/clients/http.rs`.
