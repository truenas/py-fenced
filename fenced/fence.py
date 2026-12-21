from dataclasses import dataclass, field
import enum
import logging
import signal
import sys
import time
from types import FrameType

from truenas_pydisk.info import list_disks

from fenced.disks import BATCH_SIZE, Disk, fmt_key, is_ours, open_disk, run_batch
from fenced.exceptions import PanicExit

__all__ = ("ID_FILE", "ExitCode", "Fence", "read_hostid")

logger = logging.getLogger(__name__)
ID_FILE = "/etc/machine-id"


class ExitCode(enum.Enum):
    REGISTER_ERROR = (1, "No disks available to register keys on")
    REMOTE_RUNNING = (2, "Fenced is running on the remote controller")
    RESERVE_ERROR = (3, "Too many disks failed to be reserved")
    EXCLUDE_DISKS_ERROR = (4, "Excluding all disks is not allowed")
    UNKNOWN = (5, "Unhandled exception")
    ALREADY_RUNNING = (6, "fenced is already running")
    NO_PANIC = (7, "fenced called with no panic flag")
    RESERVATION_HELD = (8, "Another host holds the reservation on a disk")


def read_hostid() -> int:
    try:
        with open(ID_FILE) as f:
            return int(f.read(8), 16)
    except Exception:
        logger.error("failed to generate unique id", exc_info=True)
        sys.exit(ExitCode.UNKNOWN.value[0])


@dataclass(slots=True, kw_only=True)
class Fence:
    interval: int
    """The time in seconds between two changes of the key."""
    exclude_disks: tuple[str, ...]
    """The names of the disks that fenced does not reserve, such as the boot disks."""
    hostid: int = 0
    """The host ID of this controller. init() reads it from `/etc/machine-id`."""
    disks: dict[str, Disk] = field(default_factory=dict)
    """The disks that this host holds, by name."""
    held: set[str] = field(default_factory=set)
    """
    The WWIDs of the disks that this host held at any time. A reload does not take
    these disks from another host.
    """
    window: int = 0
    """Where the next window of register_key() starts."""
    reload_requested: bool = False
    """True when SIGHUP asked for a reload. The loop reloads before the next key."""

    def load_disks(self) -> set[int]:
        logger.info("Clearing disks (if any)")
        self.disks.clear()

        logger.info("Loading disks")
        try:
            names = [
                name
                for name in list_disks()
                if name.startswith(("sd", "nvme")) and name not in self.exclude_disks
            ]
        except Exception:
            logger.error("Unhandled exception enumerating disks", exc_info=True)
            names = []

        unsupported = []
        remote_keys = set()
        for name in names:
            # try 2 times to read the keys since there are SSDs
            # that have a firmware bug that will actually barf
            # on this request. However, nothing is wrong with
            # the disk. If you simply send the same request
            # again after this error, it will return the data
            # requested with no errors.
            # (i'm looking at you STEC ZeusRAM)
            disk = None
            for _ in range(2):
                try:
                    disk = open_disk(self.hostid, name)
                    remote_keys.update(disk.get_keys()[1])
                    break
                except Exception:
                    logger.warning("Retrying to read keys for disk %r", name)
            else:
                unsupported.append(name)
            if disk is not None:
                self.disks[name] = disk

        if unsupported:
            logger.warning(
                "Disks without support for SCSI-3 PR: %s", ",".join(unsupported)
            )

        return remote_keys

    def remote_keys(self) -> set[int]:
        keys = set()
        for _, remote in run_batch(Disk.get_keys, self.disks.values())[0].values():
            keys |= remote
        return keys

    def reset_keys(self, counter: int) -> set[Disk]:
        """
        Take the reservation on all disks. On the disks that this host held
        before, do not take the reservation from another host. If another host
        holds one of them, it took the disk.
        """
        failed: set[Disk] = set()
        for preempt in (True, False):
            disks = [d for d in self.disks.values() if (d.wwid in self.held) != preempt]
            if disks:
                failed |= run_batch(Disk.reset_keys, disks, counter, preempt)[1]
        return failed

    def next_window(self) -> list[Disk]:
        """
        There is no reason to set keys on every disk, especially for systems
        with hundreds of them. Set the new key on at most `BATCH_SIZE` disks in
        each round, and move through the disks in their order.
        """
        disks = list(self.disks.values())
        if len(disks) <= BATCH_SIZE:
            return disks
        start = self.window % len(disks)
        self.window = start + BATCH_SIZE
        return (disks + disks)[start : start + BATCH_SIZE]

    def signal_handler(self, signum: int, frame: FrameType | None) -> None:
        if signum == signal.SIGHUP:
            self.reload_requested = True
        elif signum == signal.SIGUSR1:
            logger.info("SIGUSR1 received, logging information")
            self.log_info()

    def init(self, force: bool, reload: bool = False) -> int:
        self.hostid = read_hostid()
        logger.info("Host ID: 0x%x.", self.hostid)

        remote_keys = self.load_disks()
        if not self.disks:
            logger.error("No disks available, exiting.")
            sys.exit(ExitCode.REGISTER_ERROR.value[0])

        if not force:
            wait = 2 * self.interval + 1
            logger.info(
                "Waiting %d seconds to verify the reservation keys do not change.",
                wait,
            )
            time.sleep(wait)
            if not self.remote_keys().issubset(remote_keys):
                logger.error("Reservation keys have changed, exiting.")
                sys.exit(ExitCode.REMOTE_RUNNING.value[0])
            else:
                logger.info("Reservation keys unchanged.")

        newkey = int(time.time()) & 0xFFFFFFFF
        failed_disks = self.reset_keys(newkey)
        if failed_disks:
            foreign = [d for d in failed_disks if d.foreign_holder is not None]
            if reload:
                # On a reload, a new disk that another host holds is an ordinary
                # failure. Only a disk that this host held was taken from it.
                foreign = [d for d in foreign if d.wwid in self.held]
            if foreign:
                # Do not drop a disk that another host holds. The pool would be
                # imported on a disk that rejects the writes of this host.
                err = "Another host holds the reservation on " + ", ".join(
                    f"{d.name} ({fmt_key(d.foreign_holder)})" for d in foreign
                )
                if reload:
                    # This host has the pools imported, so panic as the loop does.
                    raise PanicExit(err)
                logger.error("%s, exiting.", err)
                sys.exit(ExitCode.RESERVATION_HELD.value[0])

            rate = int((len(failed_disks) / len(self.disks)) * 100)
            if rate > 10:
                logger.error(
                    "Failed to reset reservations on %d%% of the disks, exiting.", rate
                )
                sys.exit(ExitCode.RESERVE_ERROR.value[0])
            for disk in failed_disks:
                del self.disks[disk.name]

        self.held.update(d.wwid for d in self.disks.values())
        logger.info("Persistent reservation set on %d disks.", len(self.disks))

        return newkey

    def log_info(self) -> None:
        logger.info(", ".join(f"{d.name}: {d.wwid}" for d in self.disks.values()))

    def loop(self, key: int) -> None:
        while True:
            if self.reload_requested:
                logger.info("SIGHUP received, reloading.")
                key = self.init(True, reload=True)
                self.reload_requested = False

            key = 2 if key > 0xFFFFFFFF else key + 1
            logger.debug("Setting new key: 0x%x", key)
            self.recover(run_batch(Disk.register_key, self.next_window(), key)[1], key)
            time.sleep(self.interval)

    def recover(self, failed: set[Disk], key: int) -> None:
        """
        Handle the disks on which the change of the key failed. Panic if another
        host took one of them. Otherwise restore the reservation of this host, or
        drop the disk when that fails. The loop calls this method so that no
        reference to a dropped disk stays after the call, and its file closes.
        """
        for disk in failed:
            try:
                holder = disk.get_reservation()
            except Exception:
                logger.warning(
                    "Failed to get current reservation on %r", disk.name, exc_info=True
                )
                del self.disks[disk.name]
                continue
            else:
                if holder is not None and not is_ours(self.hostid, holder):
                    err = f"Reservation on {disk.name!r} preempted!"
                    logger.warning(err)
                    raise PanicExit(err)

            # getting here means we need to try and reset the reservations on
            # the disk. Do not preempt. If another host took the disk after the
            # read above, it must keep the disk and this host must panic.
            logger.warning("Trying to reset reservation for %r", disk.name)
            try:
                disk.reset_keys(key, preempt=False)
            except Exception:
                if disk.foreign_holder is not None:
                    err = f"Reservation on {disk.name!r} preempted!"
                    logger.warning(err)
                    raise PanicExit(err)
                logger.warning(
                    "Failed to reset reservation on %r", disk.name, exc_info=True
                )
                del self.disks[disk.name]
