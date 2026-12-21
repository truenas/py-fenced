#!/usr/bin/env python3

import argparse
import contextlib
import logging
import os
import resource
import signal
import sys
import time

from truenas_api_client import Client

from fenced.constants import FENCED_ALERT_FILE, PID_FILE
from fenced.exceptions import PanicExit
from fenced.fence import ExitCode, Fence
from fenced.logging import setup_logging

__all__ = (
    "is_running",
    "main",
    "panic",
    "parse_ed",
    "set_resource_limits",
    "update_pid_file",
)

logger = logging.getLogger(__name__)


def is_running() -> bool:
    """
    Check if there is a currently running fenced process.
    Multiple fenced processes running on the same system will
    clobber one another and will, ultimately, cause a panic.
    Ticket #48031
    Note: we need to make sure that if there is a running
    fenced process, it's not ourself :)
    """
    running = False
    with contextlib.suppress(Exception):
        with Client() as c:
            data = c.call("failover.fenced.run_info")
            if data["running"] and data["pid"]:
                if data["pid"] != os.getpid():
                    running = True

    return running


def update_pid_file() -> None:
    """
    We call this method after we have fork()'ed
    """
    with contextlib.suppress(Exception):
        with open(PID_FILE, "w+") as f:
            f.write(str(os.getpid()))


def panic(reason: object) -> None:
    """
    An unclean reboot is going to occur.
    Try to create this file and write epoch time to it. After we panic,
    middlewared will check for this file, read the epoch time in the file
    and will send an appropriate email and then remove it.
    Ticket #39114
    """
    try:
        with open(FENCED_ALERT_FILE, "w") as f:
            f.write(f"{time.time()}")
            f.flush()
            os.fsync(f.fileno())  # Be extra sure
    except Exception:
        logger.warning("Failed to write alert file", exc_info=True)

    logger.critical("FATAL: issuing an immediate panic because %s", reason)

    # enable the "magic" sysrq-triggers
    # https://www.kernel.org/doc/html/latest/admin-guide/sysrq.html
    with open("/proc/sys/kernel/sysrq", "w") as f:
        f.write("1")

    # now violently reboot
    with open("/proc/sysrq-trigger", "w") as f:
        f.write("b")


def set_resource_limits() -> None:
    """
    On an M60 HA system with 12x ES102 JBODs, we have 1255 disks which
    means when fenced tries to open each disk, kernel shuts it down
    because we're opening more than RLIMIT_NOFILE (default 1024) so we
    need to bump this to the hard limit (4096).
    """
    limits = (4096, 4096)  # soft and hard limits respectively
    resource.setrlimit(resource.RLIMIT_NOFILE, limits)


def parse_ed(value: str) -> tuple[str, ...]:
    """This method is used to parse the disks to be excluded
    from fenced. This is given to us by the caller exclusively.
    """
    parsed: list[str] = list()
    try:
        for i in value.split():
            for j in i.split(","):
                if j := j.strip():
                    parsed.append(j)
    except Exception:
        logger.error("Unexpected failure parsing exclude disks", exc_info=True)

    return tuple(parsed)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--force",
        "-f",
        action="store_true",
        help="Do not check existing disk reservations",
    )
    parser.add_argument(
        "--foreground",
        "-F",
        action="store_true",
        help="Run in foreground mode",
    )
    parser.add_argument(
        "--no-panic",
        "-np",
        action="store_true",
        help="Do not panic in case of a fatal error",
    )
    parser.add_argument(
        "--interval",
        "-i",
        default=5,
        type=int,
        help="Time in seconds between each SCSI reservation set/check",
    )
    parser.add_argument(
        "--exclude-disks",
        "-ed",
        default="",
        type=parse_ed,
        help="List of disks to be excluded from SCSI reservations."
        " (THIS CAN CAUSE PROBLEMS IF YOU DONT KNOW WHAT YOURE DOING)",
    )
    parser.add_argument(
        "--use-zpools",
        "-uz",
        action="store_true",
        help="Reserve the disks in use by the zpools detected on this system",
    )
    args = parser.parse_args()

    setup_logging(args.foreground)

    if is_running():
        rc, err = ExitCode.ALREADY_RUNNING.value
        logger.error(err)
        sys.exit(rc)

    set_resource_limits()
    fence = Fence(interval=args.interval, exclude_disks=args.exclude_disks)
    newkey = fence.init(args.force)

    if not args.foreground:
        logger.info("Entering in daemon mode.")
        if os.fork() != 0:
            sys.exit(0)
        os.setsid()
        if os.fork() != 0:
            sys.exit(0)
        os.closerange(0, 3)
    else:
        logger.info("Running in foreground mode.")

    update_pid_file()

    signal.signal(signal.SIGHUP, fence.signal_handler)
    signal.signal(signal.SIGUSR1, fence.signal_handler)

    try:
        fence.loop(newkey)
    except PanicExit as e:
        if args.no_panic:
            rc, err = ExitCode.NO_PANIC.value
            logger.warning(err, exc_info=True)
            sys.exit(rc)
        else:
            panic(e)
    except Exception:
        rc, err = ExitCode.UNKNOWN.value
        logger.critical(err, exc_info=True)
        sys.exit(rc)


if __name__ == "__main__":
    main()
