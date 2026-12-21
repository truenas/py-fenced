from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import wait as fut_wait
import logging

from libsgio import SCSIDevice as SCSI
from nvme import NvmeDevice as NVME

from fenced.scsi_generic import inquiry

SET_DISKS_CAP = 30
RESET_ATTEMPTS = 3
logger = logging.getLogger(__name__)


def fmt_key(key):
    return None if key is None else f"0x{key:x}"


def read_wwid(name):
    """
    Return the identity of a disk. The kernel keeps it from the scan of the
    disk, so this read sends no command to the disk. Unlike the device name,
    it does not change between controllers or after a reboot. A disk without
    one keys on its name.
    """
    for path in (f"/sys/block/{name}/device/wwid", f"/sys/block/{name}/wwid"):
        try:
            with open(path) as f:
                return f.read().strip()
        except OSError:
            pass
    return name


class Disks(dict):
    def __init__(self, fence):
        self.fence = fence
        self._set_disks = set()

    def add(self, disk):
        assert isinstance(disk, Disk)
        self[disk.name] = disk

    def remove(self, disk):
        self.pop(disk.name)

    def _get_set_disks(self):
        """
        There is no reason set keys on every disk, especially for systems with
        hundreds of them.
        For better performance let's cap the number of disks we set the new key
        per round to `SET_DISKS_CAP`.
        """
        if len(self) <= SET_DISKS_CAP:
            return self.values()

        newset = set(self.values()) - self._set_disks
        if newset:
            if len(newset) > SET_DISKS_CAP:
                newset = set(list(newset)[:SET_DISKS_CAP])
                self._set_disks.update(newset)
            else:
                newset.update(set(list(self.values())[: SET_DISKS_CAP - len(newset)]))
                self._set_disks = newset
            return newset
        else:
            self._set_disks = set(list(self.values())[:SET_DISKS_CAP])
            return self._set_disks

    def _run_batch(self, method, args=None, disks=None, done_callback=None):
        """
        Helper method to run a batch of a Disk method
        """
        args = args or []
        disks = disks or self.values()
        executor = ThreadPoolExecutor(max_workers=SET_DISKS_CAP)
        try:
            fs = {executor.submit(getattr(disk, method), *args): disk for disk in disks}
            done_notdone = fut_wait(fs.keys(), timeout=30)
        finally:
            executor.shutdown(wait=False)
        failed = {fs[i] for i in done_notdone.not_done}
        if failed:
            logger.warning(
                "method %r with args %r timed out for %d disk(s)",
                method,
                args,
                len(failed),
            )
        for i in done_notdone.done:
            if done_callback:
                done_callback(i, fs, failed)
            else:
                try:
                    i.result()
                except Exception:
                    disk = fs[i]
                    logger.warning(
                        "method %r with args %r for disk %r failed.",
                        method,
                        args,
                        disk,
                        exc_info=True,
                    )
                    failed.add(disk)
        return failed

    def get_keys(self):
        keys = set()
        remote_keys = set()

        def callback(i, fs, failed):
            try:
                host_key, remote_key = i.result()
                remote_keys.update(remote_key)
                if host_key is None:
                    failed.add(fs[i])
                    return
                keys.add(host_key)
            except Exception:
                failed.add(fs[i])

        failed = self._run_batch("get_keys", done_callback=callback)
        return keys, remote_keys, failed

    def register_keys(self, newkey):
        return self._run_batch("register_key", [newkey], disks=self._get_set_disks())

    def reset_keys(self, newkey, held=()):
        """
        Take the reservation on all disks. `held` is the set of WWIDs of the disks
        that this host held before. On these disks, do not take the reservation
        from another host: if another host holds one of them, it took the disk.
        """
        failed = set()
        for preempt in (True, False):
            disks = [d for d in self.values() if (d.wwid in held) != preempt]
            if disks:
                failed |= self._run_batch("reset_keys", [newkey, preempt], disks=disks)
        return failed


class Disk(object):
    def __init__(self, fence, name, log_info=None):
        self.fence = fence
        self.name = name
        self.wwid = read_wwid(name)
        self.log_info = log_info
        self.curkey = None
        self.foreign_holder = None
        self.disk = self.__parse_disk(f"/dev/{name}")

    def __repr__(self):
        return f"<Disk: {self.name}>"

    def __str__(self):
        return self.name

    def __parse_disk(self, disk):
        if disk.find("nvme") != -1:
            # enumerated as a proper nvme device
            return NVME(disk)
        elif inquiry(disk)["vendor"].lower() == "nvme":
            # tri-mode HBA on h-series platform enumerates
            # nvme devices as SCSI devices. Must check the
            # T10 vendor string from the device itself to
            # see if it's a NVMe device.
            return NVME(disk)
        else:
            return SCSI(disk)

    def get_keys(self):
        host_key = None
        remote_keys = set()
        for key in self.disk.read_keys()["keys"]:
            # First 4 bytes are the host id
            if key >> 32 == self.fence.hostid:
                host_key = key
            else:
                remote_keys.add(key)
        return (host_key, remote_keys)

    def get_reservation(self):
        return self.disk.read_reservation()

    def register_key(self, newkey):
        newkey = self.fence.hostid << 32 | (newkey & 0xFFFFFFFF)
        self.disk.update_key(self.curkey, newkey)
        self.curkey = newkey

    def reset_keys(self, newkey, preempt=True):
        """
        Make this host the reservation holder, then read the holder to make sure.
        If `preempt` is False, do not take a reservation that another host holds.

        _reset_keys() preempts the holder key that it read before. The holder
        replaces its key at each interval. If it does that between the read and
        the preempt, the preempt can complete with success and change nothing.
        Thus we read the holder again, and if it is not this host, we try again
        with the current key.
        """
        newkey = self.fence.hostid << 32 | (newkey & 0xFFFFFFFF)
        self.foreign_holder = None
        # The retries are for the race with the key replace of the other host,
        # which only a preempt can meet.
        attempts = RESET_ATTEMPTS if preempt else 1
        for attempt in range(1, attempts + 1):
            holder = None
            try:
                self._reset_keys(newkey, preempt)
            except Exception:
                logger.warning(
                    "%s: failed to reset the reservation (attempt %d of %d)",
                    self.name,
                    attempt,
                    attempts,
                    exc_info=True,
                )
            try:
                holder = self.get_reservation()["reservation"]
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

        if holder is not None and holder >> 32 != self.fence.hostid:
            self.foreign_holder = holder
        raise OSError(f"{self.name}: this host is not the reservation holder")

    def _reset_keys(self, newkey, preempt=True):
        reservation = self.get_reservation()
        if reservation["reservation"] is not None:
            if reservation["reservation"] >> 32 != self.fence.hostid:
                if not preempt:
                    # reset_keys() reads the holder and stops
                    return
                # reservation isn't ours so register new key
                # and preempt the other reservation
                self.disk.register_ignore_key(newkey)
                self.disk.preempt_key(reservation["reservation"], newkey)
            elif reservation["reservation"] >> 32 == self.fence.hostid:
                # reservation is owned by us so simply update
                # the existing reservation with the new key
                self.disk.update_key(reservation["reservation"], newkey)
        elif not self.disk.read_keys()["keys"]:
            # check to see if there are even keys on disk
            self.disk.register_new_key(newkey)
            self.disk.reserve_key(newkey)
        else:
            self.disk.register_ignore_key(newkey)
            self.disk.reserve_key(newkey)
