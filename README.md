# py-fenced

fenced makes sure that only one controller of a TrueNAS HA system can write to
the shared disks. It puts SCSI and NVMe persistent reservations on the disks and
reboots its own controller when the other controller takes a disk. middleware
starts and stops fenced during a failover.

## How it works

1. fenced makes a 64-bit key. The upper 32 bits are the host ID, which is the
   first 8 hexadecimal digits of `/etc/machine-id`. The lower 32 bits are a
   counter that starts at the current time.
2. It reads the keys on all `sd` and `nvme` disks and waits 2 × interval + 1
   seconds. If the keys of the other controller changed during the wait, the
   other controller is alive and fenced exits.
3. It takes a write exclusive reservation on each disk, reads the holder again to
   make sure, and goes into the background.
4. At each interval, it changes its key on at most 30 disks and moves through the
   disks in order. The changed keys show the other controller that this controller
   is alive.
5. If it cannot change the key on a disk, it reads the holder. If the other
   controller holds the disk, fenced reboots this controller through
   `/proc/sysrq-trigger` without a sync or an unmount. If not, fenced tries to
   restore the reservation and drops the disk when that fails.

## Usage

| Flag | Description |
|------|-------------|
| `-f`, `--force` | Take the disks without the wait in step 2. |
| `-F`, `--foreground` | Stay in the foreground. |
| `-np`, `--no-panic` | Exit with code 7 in place of the reboot. |
| `-i`, `--interval` | The seconds between two changes of the key. The default is 5. |
| `-ed`, `--exclude-disks` | The names of the disks to leave alone, separated by commas or spaces. middleware gives the boot disks here. |
| `-uz`, `--use-zpools` | Not used. |

Do not use `--force` on the standby controller. It takes the disks from the active
controller, and the fenced on the active controller then reboots it.

### Exit codes

fenced goes into the background only after it takes the disks, so the caller gets
an exit code of 0 only when the start was successful.

| Code | Name | Cause |
|------|------|-------|
| 1 | `REGISTER_ERROR` | There are no disks to reserve. |
| 2 | `REMOTE_RUNNING` | The keys of the other controller changed during the wait. |
| 3 | `RESERVE_ERROR` | More than 10% of the disks could not be reserved. |
| 4 | `EXCLUDE_DISKS_ERROR` | Not used. |
| 5 | `UNKNOWN` | There was an unhandled exception, or the host ID could not be read. |
| 6 | `ALREADY_RUNNING` | fenced already runs on this controller. |
| 7 | `NO_PANIC` | The other controller took a disk and `--no-panic` was set. |
| 8 | `RESERVATION_HELD` | The other controller kept the reservation on a disk. |

### Signals and files

- `SIGHUP` loads the disks again and takes the new ones without the wait.
- `SIGUSR1` writes the name and the WWID of each disk to the log.
- The log is `/var/log/fenced.log`.
- The paths that middleware also uses are in `fenced/constants.py`.

## Development

Read [AGENTS.md](AGENTS.md) first. It has the rules for the code, the parts that
middleware depends on and the tests to do on an HA pair.

`main.py` has the command line and the reboot, `fence.py` has the start and the
loop, and `disks.py` has the commands for one disk.

The checks also run on macOS and do not need disks. truenas_pydisk and
truenas_api_client are not on PyPI, so get them from GitHub:

```sh
PYDISK="git+https://github.com/truenas/truenas_pydisk.git"
CLIENT="git+https://github.com/truenas/api_client.git"

ruff check
ruff format --check
uvx --python 3.13 --with "$PYDISK" --with "$CLIENT" mypy
uvx --python 3.13 --with "$PYDISK" --with "$CLIENT" mypy --platform linux
uvx --python 3.13 --with "$PYDISK" --with "$CLIENT" pytest
```

## License

LGPL-3.0-or-later. See [LICENSE](LICENSE).
