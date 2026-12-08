# Dispatch bench label spool

A dispatch bench submits label jobs on a persistent Unix socket and checks their progress while the printer is busy. The spool runs one FIFO worker per device. With a single `--device` it drives one printer. With `--devices` it manages two printers, lets the operator switch the live device online without restarting, and reconciles every job against the printers' paper journals so each job ejects at most one physical sheet across both machines. The repository includes a printer emulator that appends the labels it emits to a paper journal. The journal gives a bench operator an independent record even if a device acknowledgement goes missing. The emulator and demonstration labels are synthetic.

Python 3.11, standard library only, on a system with Unix sockets. Run from the repository root.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B acceptance.py
```

The demo starts both processes in a temporary directory and uses one dispatch connection through the whole run. Expected output:

```text
while_ack_held crate-17=printing crate-18=queued paper=crate-17
after_lost_ack crate-17=uncertain crate-18=printed west_sheet=2 paper=crate-17,crate-18
```

`acceptance.py` runs the full two-device walkthrough (failed switch, online switch with one sheet per job, process restart reconciliation, dropped acknowledgement, and the pickup race).

## Dispatch socket

Start a printer with `python3 -B printer_fixture.py --socket /path/device.sock --name west --paper /path/paper.ndjson`. Start the spool in single-device mode with `python3 -B spool.py --socket /path/spool.sock --device /path/device.sock`, preserving the original startup. For two devices add `--devices /path/devices.json`; the file is a JSON array of exactly two entries `{"printer","socket","paper"}` with the device name, its absolute Unix socket path and its absolute on-site paper journal path. The two devices must use distinct names, sockets and journals, each printer counts its own sheets from 1, and the `--device` socket must be one of the two entries (it selects the initial device). Each message is a UTF-8 JSON object followed by a newline, at most 4096 bytes including the newline. Requests and replies are in order on each connection.

| Request | Behavior |
|---|---|
| `{"op":"submit","job":"crate-17","label":"CRATE 17 / NORTH"}` | Accepts a new job as `queued`. Repeating its identity and label returns its current state. Reusing the identity with another label returns `job_conflict`. |
| `{"op":"status","job":"crate-17"}` | Returns `queued`, `printing`, `printed`, or `uncertain`. A `printed` job carries its `printer` and `sheet` receipt. Other states have `receipt:null`. An absent identity returns `unknown_job`. |
| `{"op":"health"}` | Returns the count of queued and printing jobs. |
| `{"op":"switch","printer":"east"}` | Two-device mode only. On success returns `{"ok":true,"printer":"east"}`. An unregistered device returns `bad_request`; an unreachable target, or one that answers with a different printer identity, returns `printer_unavailable` and leaves the original dispatch target in place. |
| `{"op":"pickup","job":"A","printer":"west","sheet":1,"collector":"crew-1"}` | Two-device mode only. Hands one physical sheet to one collector. See Pickup below. |

### Switching and single-sheet guarantee

After a successful switch, jobs not yet printed and every later submission go to the new device in submission order, even while the old device is still stuck before output or waiting on an acknowledgement. The service PID, the dispatch connection and accepted job identities are all retained; new work is never held behind the old device's gate or an old acknowledgement timeout.

Each job produces at most one sheet across both journals. A command that may still print (a gate held before output, or an acknowledgement dropped after output) is never retried against the same device process. On a switch the spool sends a `cancel` for the held command on a separate connection so the old gate cannot release a duplicate later; each `print` also carries an idempotency `token`, and the fixture refuses to eject a second sheet for a terminal token. When a device process exits and a process of the same name comes back on the original socket and journal, the spool reoffers only the still-pending jobs; jobs whose sheet already appears in the journal are skipped. The paper journals are watched continuously, so once a sheet physically exists, `status` reports its real `{printer,sheet}` as `printed` even if the device is paused and never acknowledged, and an unexpected duplicate sheet for the same job is treated as a fatal journal error rather than silently double-printed.

### Pickup

`collector`, `job` and `printer` use the identifier format and `sheet` must be a positive integer; any malformed field returns `bad_request`. An unknown job returns `unknown_job`, a job with no physical sheet yet returns `not_ready`, and a sheet whose `{printer,sheet}` does not match the physical record returns `wrong_sheet` without reserving anything. The first correct scan wins and returns `ok:true` with the four business fields echoed back. In the same service process the winning collector retrying with the same physical sheet gets the original success result, while any other collector presenting that sheet receives `picked_up`. Concurrent correct scans resolve to exactly one winner.

Job and printer identities contain 1–48 ASCII letters, digits, hyphens or underscores, starting with a letter or digit. Labels contain 1–128 printable characters and at most 384 UTF-8 bytes. The spool accepts up to 32 active jobs and retains up to 512 identities in memory for the process lifetime. New admissions beyond either limit return `queue_full`. Errors use `{"ok":false,"error":"…"}`. Invalid request fields yield `bad_request`. An invalid message frame yields `bad_frame` followed by a connection close. Without `--devices`, `switch` and `pickup` are not part of the protocol and the original single-device behavior is unchanged.

The device deadline defaults to two seconds (`--ack-timeout`). A missing or unusable reply leaves the job `uncertain` and the worker continues. The spool never retries a device command automatically within the same device process. The fixture models sheets in append order, with a per-printer sequence and the original job and label, and syncs each record before acknowledging. Repeating a device `print` command with a new token can eject another sheet; replaying a terminal token cannot. Device controls accept a `fault` with `job`, `hold` (`"before"`, `"after"`, or `null`), and `drop_ack` (boolean), `observe` to see that job's phase, `cancel` to neutralize a held command so it cannot print after a switch, and `release` to unblock it. These controls belong to the local fixture socket. A spool restart clears its queue and status history. The paper journals remain available for inspection, and a stale spool listening socket left by a killed process is reclaimed on startup only when nothing is accepting on it.
