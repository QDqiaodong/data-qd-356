# Dispatch bench label spool

A dispatch bench submits label jobs on a persistent Unix socket and checks their progress while the printer is busy. The spool runs one FIFO worker against a single device. The repository includes a separate printer emulator that appends the labels it emits to a paper journal. The journal gives a bench operator an independent record even if a device acknowledgement goes missing. The emulator and demonstration labels are synthetic.

Python 3.11, standard library only, on a system with Unix sockets. Run from the repository root.

```sh
python3 -B -m unittest -v
python3 -B demo.py
```

The demo starts both processes in a temporary directory and uses one dispatch connection through the whole run. Expected output:

```text
while_ack_held crate-17=printing crate-18=queued paper=crate-17
after_lost_ack crate-17=uncertain crate-18=printed west_sheet=2 paper=crate-17,crate-18
```

## Dispatch socket

Start the printer with `python3 -B printer_fixture.py --socket /path/device.sock --name west --paper /path/paper.ndjson` and the spool with `python3 -B spool.py --socket /path/spool.sock --device /path/device.sock`. Use short filesystem paths in a private local directory. Each message is a UTF-8 JSON object followed by a newline, at most 4096 bytes including the newline. Requests and replies are in order on each connection.

| Request | Behavior |
|---|---|
| `{"op":"submit","job":"crate-17","label":"CRATE 17 / NORTH"}` | Accepts a new job as `queued`. Repeating its identity and label returns its current state. Reusing the identity with another label returns `job_conflict`. |
| `{"op":"status","job":"crate-17"}` | Returns `queued`, `printing`, `printed`, or `uncertain`. A `printed` job carries its `printer` and `sheet` receipt. Other states have `receipt:null`. An absent identity returns `unknown_job`. |
| `{"op":"health"}` | Returns the count of queued and printing jobs. |

Job and printer identities contain 1–48 ASCII letters, digits, hyphens or underscores, starting with a letter or digit. Labels contain 1–128 printable characters and at most 384 UTF-8 bytes. The spool accepts up to 32 active jobs and retains up to 512 identities in memory for the process lifetime. New admissions beyond either limit return `queue_full`. Errors use `{"ok":false,"error":"…"}`. Invalid request fields yield `bad_request`. An invalid message frame yields `bad_frame` followed by a connection close.

The device deadline defaults to two seconds (`--ack-timeout`). A missing or unusable reply leaves the job `uncertain` and the worker continues. The spool never retries a device command automatically. The fixture models sheets in append order, with a per-printer sequence and the original job and label, and syncs each record before acknowledging. Repeating a device `print` command can eject another sheet. Device controls accept a `fault` with `job`, `hold` (`"before"`, `"after"`, or `null`), and `drop_ack` (boolean), `observe` to see that job's phase, and `release` to unblock it. These controls belong to the local fixture socket. A spool restart clears its queue and status history. The paper journal remains available for inspection.
