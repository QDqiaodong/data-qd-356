# Dispatch bench label spool

A dispatch bench submits label jobs on a persistent Unix socket and checks their progress while the printer is busy. The spool runs one FIFO worker per device. With a single `--device` it drives one printer. With `--devices` it manages two printers, lets the operator switch the live device online without restarting, and reconciles every job against the printers' paper journals so each job ejects at most one physical sheet across both machines. The repository includes a printer emulator that appends the labels it emits to a paper journal. The journal gives a bench operator an independent record even if a device acknowledgement goes missing. The emulator and demonstration labels are synthetic.

Python 3.11, standard library only, on a system with Unix sockets. Run from the repository root.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B acceptance.py
python3 -B acceptance_kit.py
```

The demo starts both processes in a temporary directory and uses one dispatch connection through the whole run. Expected output:

```text
while_ack_held crate-17=printing crate-18=queued paper=crate-17
after_lost_ack crate-17=uncertain crate-18=printed west_sheet=2 paper=crate-17,crate-18
```

`acceptance.py` runs the full two-device walkthrough (failed switch, online switch with one sheet per job, process restart reconciliation, dropped acknowledgement, and the pickup race). `acceptance_kit.py` runs the tearable-kit walkthrough: a three-sheet kit held before its second sheet, the rush that still prints on the free machine, a same-journal restart that keeps the partial prefix, the wrong/correct pickup ranges, and a second kit whose partial prefix is voided as `spoiled` on a switch.

## Dispatch socket

Start a printer with `python3 -B printer_fixture.py --socket /path/device.sock --name west --paper /path/paper.ndjson`. Start the spool in single-device mode with `python3 -B spool.py --socket /path/spool.sock --device /path/device.sock`, preserving the original startup. For two devices add `--devices /path/devices.json`; the file is a JSON array of exactly two entries `{"printer","socket","paper"}` with the device name, its absolute Unix socket path and its absolute on-site paper journal path. The two devices must use distinct names, sockets and journals, each printer counts its own sheets from 1, and the `--device` socket must be one of the two entries (it selects the initial device). Each message is a UTF-8 JSON object followed by a newline, at most 4096 bytes including the newline. Requests and replies are in order on each connection.

| Request | Behavior |
|---|---|
| `{"op":"submit","job":"crate-17","label":"CRATE 17 / NORTH"}` | Accepts a new job as `queued`. Repeating its identity and label returns its current state. Reusing the identity with another label returns `job_conflict`. In two-device mode an optional `"priority":"rush"` is accepted; see Rush routing. |
| `{"op":"status","job":"crate-17"}` | Returns `queued`, `printing`, `printed`, or `uncertain`. A `printed` job carries its `printer` and `sheet` receipt. Other states have `receipt:null`. An absent identity returns `unknown_job`. |
| `{"op":"health"}` | Returns the count of queued and printing jobs. |
| `{"op":"printers"}` | Two-device mode only. Returns each registered printer and whether the spool currently sees it online. |
| `{"op":"switch","printer":"east"}` | Two-device mode only. On success returns `{"ok":true,"printer":"east"}`. An unregistered device returns `bad_request`; an unreachable target, or one that answers with a different printer identity, returns `printer_unavailable` and leaves the original dispatch target in place. A pending kit follows the bench but never splits. |
| `{"op":"pickup","job":"A","printer":"west","sheet":1,"collector":"crew-1"}` | Two-device mode only. Hands one physical sheet to one collector. A kit member is never accepted here and returns `kit_only`. See Pickup below. |
| `{"op":"kit_submit","kit":"K","parts":[{"job":"a","label":"…"},…]}` | Two-device mode only. Admits an ordered kit of 2–8 distinct `{job,label}` members as one all-or-nothing unit. See Kit labels below. |
| `{"op":"kit_status","kit":"K"}` | Two-device mode only. Returns `{ok,kit,state,receipt,spoiled}`; an unknown kit returns `unknown_kit`. |
| `{"op":"kit_pickup","kit":"K","printer":"west","first":1,"count":3,"collector":"crew-1"}` | Two-device mode only. Hands the whole contiguous kit to one collector against the complete receipt. See Kit pickup below. |

### Switching and single-sheet guarantee

After a successful switch, jobs not yet printed and every later submission go to the new device in submission order, even while the old device is still stuck before output or waiting on an acknowledgement. The service PID, the dispatch connection and accepted job identities are all retained; new work is never held behind the old device's gate or an old acknowledgement timeout.

Each job produces at most one sheet across both journals. A command that may still print (a gate held before output, or an acknowledgement dropped after output) is never retried against the same device process. On a switch the spool sends a `cancel` for the held command on a separate connection so the old gate cannot release a duplicate later; each `print` also carries an idempotency `token`, and the fixture refuses to eject a second sheet for a terminal token. When a device process exits and a process of the same name comes back on the original socket and journal, the spool reoffers only the still-pending jobs; jobs whose sheet already appears in the journal are skipped. The paper journals are watched continuously, so once a sheet physically exists, `status` reports its real `{printer,sheet}` as `printed` even if the device is paused and never acknowledged, and an unexpected duplicate sheet for the same job is treated as a fatal journal error rather than silently double-printed.

### Pickup

`collector`, `job` and `printer` use the identifier format and `sheet` must be a positive integer; any malformed field returns `bad_request`. An unknown job returns `unknown_job`, a job with no physical sheet yet returns `not_ready`, and a sheet whose `{printer,sheet}` does not match the physical record returns `wrong_sheet` without reserving anything. The first correct scan wins and returns `ok:true` with the four business fields echoed back. In the same service process the winning collector retrying with the same physical sheet gets the original success result, while any other collector presenting that sheet receives `picked_up`. Concurrent correct scans resolve to exactly one winner. A job that belongs to a kit is never collected through this entrance: it returns `kit_only`, and its loose or spoiled sheets cannot be handed out individually.

### Kit labels

A face label, box label and stub must stay together as one tearable set, so `kit_submit` takes a `kit` number and an ordered `parts` list of 2–8 distinct `{job,label}` members. The kit number, member numbers and labels keep their original formats, and member numbers share the ordinary job identity space: an occupied member cannot be admitted as a normal loose job (the ordinary `submit` returns `job_conflict`), and a member whose stored label differs returns `job_conflict` as well. Resubmitting the same kit number with the identical ordered content is a retry and returns the current result; the same kit number with different identity or content returns `job_conflict`. Admission is all-or-nothing. The limits of 32 pending jobs and 512 retained identities still apply, kit members count against them, and at most one unfinished kit is accepted at a time; exceeding any of these returns `queue_full`. A kit's member slots are only returned to the pending-work pool when the whole kit completes.

`kit_submit` and `kit_status` return `{ok,kit,state,receipt,spoiled}` with `state` of `pending` or `printed`. A complete kit must be one machine, one contiguous tearable range in submission order; the journal still identifies each sheet by its original `job` and `label`. Before completion `receipt` is `null`; afterwards it is `{printer,first,count}`. Delivery still works when the last sheet has physically printed while its device acknowledgement is stranded, because the paper watcher converges the state. Printing starts on the printer selected at admission and a `switch` never splits a kit. If only part of a kit has printed and that printer exits and is restarted on its original journal, the kit keeps the prefix and simply continues, so the finished range is still contiguous. A switch may instead void the partial prefix and reprint the whole kit once the old attempt is known not to print anymore. `spoiled` is an array of ranges in the same shape as a receipt and holds at most one short-of-complete prefix. No physical kit sheet may exist outside the final kit range and the spoiled ranges.

### Kit pickup

`kit_pickup` takes `kit,printer,first,count,collector`. An unknown kit returns `unknown_kit`, an unfinished kit returns `not_ready`, and a range whose printer, first sheet or count does not match the complete receipt returns `wrong_sheet`. The first correct scan wins; the winner's exact retry returns the same success receipt, while any other collector scanning the same correct kit receives `picked_up`. The success reply echoes `ok:true` plus the five business fields. Spoiled prefixes and individual members are never deliverable.

### Rush routing

In two-device mode an ordinary `submit` may carry `"priority":"rush"`. While an unfinished kit occupies one printer, if the other printer is reachable and has no earlier pending job, the rush physically prints on the other printer instead of waiting behind the kit's gate. When the kit does not occupy a printer, or the other printer already holds an earlier pending job, the rush follows the ordinary dispatch rules. Ordinary status, pickup, queue ordering and the single-device entrance are unchanged, and the rush priority is rejected in single-device mode.

Job and printer identities contain 1–48 ASCII letters, digits, hyphens or underscores, starting with a letter or digit. Labels contain 1–128 printable characters and at most 384 UTF-8 bytes. The spool accepts up to 32 active jobs and retains up to 512 identities in memory for the process lifetime. New admissions beyond either limit return `queue_full`. Errors use `{"ok":false,"error":"…"}`. Invalid request fields yield `bad_request`. An invalid message frame yields `bad_frame` followed by a connection close. Without `--devices`, `switch`, `pickup`, `printers`, the `kit_*` operations and the rush priority are not part of the protocol and the original single-device behavior is unchanged.

The device deadline defaults to two seconds (`--ack-timeout`). A missing or unusable reply leaves the job `uncertain` and the worker continues. The spool never retries a device command automatically within the same device process. The fixture models sheets in append order, with a per-printer sequence and the original job and label, and syncs each record before acknowledging. Repeating a device `print` command with a new token can eject another sheet; replaying a terminal token cannot. Device controls accept a `fault` with `job`, `hold` (`"before"`, `"after"`, or `null`), and `drop_ack` (boolean), `observe` to see that job's phase, `cancel` (optionally carrying the exact `token` to void) to neutralize one held attempt so it cannot print after a switch, and `release` to unblock it. A cancel is scoped to one attempt of one job: the released old gate cannot replay its terminal token into a second sheet, but a later attempt with a fresh token on the same restarted or reselected printer may still print. These controls belong to the local fixture socket. A spool restart clears its queue and status history. The paper journals remain available for inspection, and a stale spool listening socket left by a killed process is reclaimed on startup only when nothing is accepting on it.
