from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, wait
from dataclasses import dataclass
import io
import logging
from typing import Protocol

from truenas_pydisk import nvme, scsi
from truenas_pydisk.info import read_inquiry, read_wwid

__all__ = (
    "BATCH_SIZE",
    "BATCH_TIMEOUT",
    "RESET_ATTEMPTS",
    "Disk",
    "Reservations",
    "fmt_key",
    "is_ours",
    "make_key",
    "open_disk",
    "pr_module",
    "run_batch",
)

BATCH_SIZE = 30
BATCH_TIMEOUT = 30
RESET_ATTEMPTS = 3
logger = logging.getLogger(__name__)


class Reservations(Protocol):
    """The functions that `truenas_pydisk.scsi` and `truenas_pydisk.nvme` both have."""

    def read_keys(self, fd: int) -> tuple[int, ...]: ...
    def read_reservation(self, fd: int) -> int | None: ...
    def register_new_key(self, fd: int, key: int) -> None: ...
    def register_ignore_key(self, fd: int, key: int) -> None: ...
    def update_key(self, fd: int, *, key: int, new_key: int) -> None: ...
    def reserve_key(self, fd: int, key: int) -> None: ...
    def preempt_key(self, fd: int, *, key: int, preempted_key: int) -> None: ...


def fmt_key(key: int | None) -> str | None:
    return None if key is None else f"0x{key:x}"


def make_key(hostid: int, counter: int) -> int:
    return hostid << 32 | (counter & 0xFFFFFFFF)


def is_ours(hostid: int, key: int) -> bool:
    return key >> 32 == hostid


def pr_module(name: str) -> Reservations:
    """
    Return the module that sends the reservation commands to the disk. A tri-mode
    HBA shows an NVMe disk as an sd device with the vendor NVMe, and the disk
    accepts only the NVMe commands.
    """
    device = f"/sys/block/{name}/device"
    if name.startswith("nvme") or read_inquiry(device)[0].lower() == "nvme":
        return nvme
    return scsi


@dataclass(slots=True, kw_only=True, eq=False)
class Disk:
    name: str
    """The name of the disk in `/dev`, for example `sda` or `nvme0n1`."""
    wwid: str
    """
    The WWID of the disk, or its name when it has none. The WWID does not change
    between controllers or after a reboot.
    """
    hostid: int
    """The host ID of this controller, which is the upper 32 bits of its keys."""
    pr: Reservations
    """The module that sends the reservation commands to the disk."""
    file: io.FileIO | None
    """
    The open disk. It closes when the last reference goes, so a thread that still
    sends a command to the disk keeps it open.
    """
    fd: int
    """The file descriptor of `file`."""
    curkey: int | None = None
    """The key of this host on the disk, or `None` before this host takes it."""
    foreign_holder: int | None = None
    """The key of another host that kept the disk when reset_keys() failed."""

    def get_keys(self) -> tuple[int | None, set[int]]:
        host_key = None
        remote_keys = set()
        for key in self.pr.read_keys(self.fd):
            if is_ours(self.hostid, key):
                host_key = key
            else:
                remote_keys.add(key)
        return host_key, remote_keys

    def get_reservation(self) -> int | None:
        return self.pr.read_reservation(self.fd)

    def register_key(self, counter: int) -> None:
        # Each disk that the loop sees has a key from reset_keys().
        assert self.curkey is not None
        newkey = make_key(self.hostid, counter)
        self.pr.update_key(self.fd, key=self.curkey, new_key=newkey)
        self.curkey = newkey

    def reset_keys(self, counter: int, preempt: bool = True) -> None:
        """
        Make this host the reservation holder, then read the holder to make sure.
        If `preempt` is False, do not take a reservation that another host holds.

        take() preempts the holder key that it read before. The holder replaces
        its key at each interval. If it does that between the read and the
        preempt, the preempt can complete with success and change nothing. Thus
        we read the holder again, and if it is not this host, we try again with
        the current key.
        """
        newkey = make_key(self.hostid, counter)
        self.foreign_holder = None
        # The retries are for the race with the key replace of the other host,
        # which only a preempt can meet.
        attempts = RESET_ATTEMPTS if preempt else 1
        for attempt in range(1, attempts + 1):
            holder = None
            try:
                self.take(newkey, preempt)
            except Exception:
                logger.warning(
                    "%s: failed to reset the reservation (attempt %d of %d)",
                    self.name,
                    attempt,
                    attempts,
                    exc_info=True,
                )
            try:
                holder = self.get_reservation()
            except Exception:
                logger.warning(
                    "%s: failed to read the reservation (attempt %d of %d)",
                    self.name,
                    attempt,
                    attempts,
                    exc_info=True,
                )
                continue
            if holder == newkey:
                self.curkey = newkey
                return
            logger.warning(
                "%s: reservation holder is %s, not %s (attempt %d of %d)",
                self.name,
                fmt_key(holder),
                fmt_key(newkey),
                attempt,
                attempts,
            )

        if holder is not None and not is_ours(self.hostid, holder):
            self.foreign_holder = holder
        raise OSError(f"{self.name}: this host is not the reservation holder")

    def take(self, newkey: int, preempt: bool) -> None:
        """
        Send the commands that make `newkey` the reservation holder. When no host
        holds the disk, register `newkey` and reserve the disk with it. When this
        host holds the disk, replace its key with `newkey`. When another host holds
        the disk, preempt it only if `preempt` is True. reset_keys() reads the
        holder after this call to make sure.
        """
        holder = self.get_reservation()
        if holder is None:
            if self.pr.read_keys(self.fd):
                self.pr.register_ignore_key(self.fd, newkey)
            else:
                self.pr.register_new_key(self.fd, newkey)
            self.pr.reserve_key(self.fd, newkey)
        elif is_ours(self.hostid, holder):
            self.pr.update_key(self.fd, key=holder, new_key=newkey)
        elif preempt:
            self.pr.register_ignore_key(self.fd, newkey)
            self.pr.preempt_key(self.fd, key=newkey, preempted_key=holder)


def open_disk(hostid: int, name: str) -> Disk:
    file = open(f"/dev/{name}", "rb", buffering=0)
    return Disk(
        name=name,
        wwid=read_wwid(name) or name,
        hostid=hostid,
        pr=pr_module(name),
        file=file,
        fd=file.fileno(),
    )


def run_batch[T](
    func: Callable[..., T], disks: Iterable[Disk], *args: object
) -> tuple[dict[Disk, T], set[Disk]]:
    """
    Call `func(disk, *args)` for each disk in threads. Return the results of the
    calls that worked and the set of disks that failed or did not finish in time.

    Each call has a new pool, because the threads of a pool do not survive the
    fork into a daemon. The pool does not wait for a disk that does not answer.
    """
    executor = ThreadPoolExecutor(max_workers=BATCH_SIZE)
    try:
        futures = {executor.submit(func, disk, *args): disk for disk in disks}
        done, not_done = wait(futures, timeout=BATCH_TIMEOUT)
    finally:
        executor.shutdown(wait=False)
    failed = {futures[future] for future in not_done}
    if failed:
        logger.warning(
            "%s with args %r timed out for %d disk(s)",
            func.__name__,
            args,
            len(failed),
        )
    results = {}
    for future in done:
        disk = futures[future]
        # Do not raise the error again in this frame. Its traceback would then hold
        # this frame and with it every disk of the batch in a reference cycle.
        if (error := future.exception()) is None:
            results[disk] = future.result()
        else:
            logger.warning(
                "%s with args %r for disk %s failed.",
                func.__name__,
                args,
                disk.name,
                exc_info=error,
            )
            failed.add(disk)
    return results, failed
