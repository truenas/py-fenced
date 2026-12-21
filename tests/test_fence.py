# The fake drives need no hardware.
import gc
import logging
import os
import threading
import weakref

import pytest
from truenas_pydisk import nvme, scsi

from fenced import disks as disks_module
from fenced import fence as fence_module
from fenced.disks import BATCH_SIZE, Disk, run_batch
from fenced.exceptions import PanicExit
from fenced.fence import ExitCode, Fence

logging.disable(logging.CRITICAL)
ME, OTHER = 0x3BCA1DB4, 0xA3BD2F53


class Drive:
    """
    Reservation state of one disk. While the other host is the holder, it
    replaces its key right after we read the reservation (its fenced loop),
    `rotations` times. If `strict` is False, a preempt that names a key that
    is not registered completes with success and changes nothing (as the
    WUS5EC1C1ESP7Y4 with firmware RC910001 does). If `strict` is True, it
    fails with a reservation conflict. The values in `reads` are returned
    first, one for each read of the reservation. The reads whose numbers are
    in `fail_reads` fail.
    """

    def __init__(self, rotations=0, strict=False):
        self.holder = OTHER << 32 | 0x8A23
        self.keys = {self.holder}
        self.rotations = rotations
        self.strict = strict
        self.reads = []
        self.fail_reads = set()
        self.read_count = 0

    def read_reservation(self, fd):
        self.read_count += 1
        if self.read_count in self.fail_reads:
            raise OSError("read failed")
        if self.reads:
            return self.reads.pop(0)
        holder = self.holder
        if self.rotations and self.holder >> 32 == OTHER:
            self.rotations -= 1
            self.update_key(fd, key=self.holder, new_key=self.holder + 1)
        return holder

    def read_keys(self, fd):
        return tuple(self.keys)

    def register_ignore_key(self, fd, key):
        self.keys = {k for k in self.keys if k >> 32 != key >> 32} | {key}

    def preempt_key(self, fd, *, key, preempted_key):
        if preempted_key not in self.keys:
            if self.strict:
                raise OSError("Reservation Conflict")
            return
        self.keys.discard(preempted_key)
        if preempted_key == self.holder:
            self.holder = key

    def update_key(self, fd, *, key, new_key):
        if key not in self.keys:
            raise OSError("Reservation Conflict")
        self.keys.discard(key)
        self.keys.add(new_key)
        if self.holder == key:
            self.holder = new_key


class BrokenDrive:
    def __getattr__(self, name):
        def fail(*args, **kwargs):
            raise OSError("I/O error")

        return fail


def make_fence(monkeypatch, drives, wwids=None, exclude=()):
    """
    Make a Fence for this host that finds the disks in `drives`. Change `drives`
    and `wwids` to change what the next load of the disks finds.
    """
    wwids = {} if wwids is None else wwids

    def open_disk(hostid, name):
        wwid = wwids.get(name, f"wwid-{name}")
        drive = drives[name]
        return Disk(name=name, wwid=wwid, hostid=hostid, pr=drive, file=None, fd=-1)

    monkeypatch.setattr(fence_module, "read_hostid", lambda: ME)
    monkeypatch.setattr(fence_module, "list_disks", lambda: tuple(drives))
    monkeypatch.setattr(fence_module, "open_disk", open_disk)
    return Fence(interval=0, exclude_disks=exclude, hostid=ME)


def healthy(count):
    return {f"sd{i}": Drive() for i in range(count)}


def exit_code(func):
    try:
        func()
    except SystemExit as e:
        return e.code
    return 0


def test_key_changes_between_read_and_preempt(monkeypatch):
    drive = Drive(rotations=1)
    make_fence(monkeypatch, {"sda": drive}).init(True)
    assert drive.holder == ME << 32 | drive.holder & 0xFFFFFFFF, hex(drive.holder)


def test_preempt_conflict_is_retried(monkeypatch):
    drive = Drive(rotations=1, strict=True)
    make_fence(monkeypatch, {"sda": drive}).init(True)
    assert drive.holder >> 32 == ME, hex(drive.holder)


def test_other_host_keeps_the_disk(monkeypatch):
    fence = make_fence(monkeypatch, {**healthy(19), "sdz": Drive(rotations=99)})
    assert exit_code(lambda: fence.init(True)) == ExitCode.RESERVATION_HELD.value[0]


def test_forced_start_drops_a_dead_disk(monkeypatch):
    # A dead disk must not stop a forced takeover. The 10% rule applies.
    fence = make_fence(monkeypatch, {**healthy(19), "sdz": BrokenDrive()})
    fence.init(True)
    assert "sdz" not in fence.disks and len(fence.disks) == 19


def test_one_failed_read_does_not_fail_the_disk(monkeypatch):
    # The read after the takeover (read 2) fails. The next try finds this host as the holder.
    drive = Drive()
    drive.fail_reads = {2}
    fence = make_fence(monkeypatch, {**healthy(19), "sdz": drive})
    fence.init(True)
    assert "sdz" in fence.disks and drive.holder >> 32 == ME, hex(drive.holder)


def take_over(drive):
    # The other host preempts this host. It holds the disk, and the key of this host is gone.
    drive.holder = OTHER << 32 | 0x9000
    drive.keys = {drive.holder}


def reload_panics(fence):
    try:
        fence.init(True, reload=True)
    except PanicExit:
        return True
    return False


def test_old_holder_does_not_outlive_a_failed_read(monkeypatch):
    # Try 1 meets the race and reads the other host. Try 2 takes the disk, but
    # the reads from then on fail. The holder is unknown, so this is an
    # ordinary failure, not code 8.
    drive = Drive(rotations=1)
    drive.fail_reads = {4, 5, 6}
    fence = make_fence(monkeypatch, {**healthy(19), "sdz": drive})
    assert exit_code(lambda: fence.init(True)) == 0
    assert "sdz" not in fence.disks


def test_reload_does_not_take_back_a_disk(monkeypatch):
    # This host held the disk. The other host took it, and a reload came
    # before the loop found it. The reload must panic and not preempt.
    drive = Drive()
    fence = make_fence(monkeypatch, {"sda": drive})
    fence.init(True)
    take_over(drive)
    holder = drive.holder
    assert reload_panics(fence)
    assert drive.holder == holder, hex(drive.holder)


def test_reload_ignores_a_new_disk_that_another_host_holds(monkeypatch):
    # A disk added after the start that another host keeps is an ordinary
    # failure. It must not panic the active controller.
    drives = healthy(19)
    fence = make_fence(monkeypatch, drives)
    fence.init(True)
    drives["sdz"] = Drive(rotations=99)
    assert not reload_panics(fence)
    assert "sdz" not in fence.disks and len(fence.disks) == 19


def test_held_disks_follow_the_wwid(monkeypatch):
    # The held disk comes back as sdb, and a different disk now has its old
    # name sda. The held disk must not be taken back, and the new one is taken.
    held, new = Drive(), Drive()
    drives, wwids = {"sda": held}, {"sda": "naa.held"}
    fence = make_fence(monkeypatch, drives, wwids)
    fence.init(True)
    take_over(held)
    drives.clear()
    drives.update({"sdb": held, "sda": new})
    wwids.update({"sdb": "naa.held", "sda": "naa.new"})
    assert reload_panics(fence)
    assert held.holder >> 32 == OTHER and new.holder >> 32 == ME


def test_dropped_disk_stays_held(monkeypatch):
    # The loop dropped the disk from its list, and then the other host took
    # it. A reload must not take it back.
    drive = Drive()
    fence = make_fence(monkeypatch, {"sda": drive})
    fence.init(True)
    del fence.disks["sda"]
    take_over(drive)
    assert reload_panics(fence)
    assert drive.holder >> 32 == OTHER


def test_reload_takes_a_new_disk(monkeypatch):
    # A disk added after a takeover can still have the reservation of the old host.
    drive = Drive()
    make_fence(monkeypatch, {"sda": drive}).init(True, reload=True)
    assert drive.holder >> 32 == ME, hex(drive.holder)


def test_load_disks_when_first_disk_fails(monkeypatch):
    fence = make_fence(monkeypatch, {"sda": Drive(), "sdb": Drive()})
    opener = fence_module.open_disk

    def open_disk(hostid, name):
        if name == "sda":
            raise OSError("cannot open")
        return opener(hostid, name)

    monkeypatch.setattr(fence_module, "open_disk", open_disk)
    fence.load_disks()
    assert list(fence.disks) == ["sdb"], list(fence.disks)


def test_load_disks_keeps_only_sd_and_nvme(monkeypatch):
    # The other disks of list_disks() have no persistent reservations.
    names = ("sda", "sdb", "nvme0n1", "pmem0", "vda", "xvda")
    fence = make_fence(monkeypatch, {n: Drive() for n in names}, exclude=("sdb",))
    fence.load_disks()
    assert sorted(fence.disks) == ["nvme0n1", "sda"], list(fence.disks)


def test_window_moves_through_all_disks(monkeypatch):
    fence = make_fence(monkeypatch, healthy(BATCH_SIZE * 2 + 10))
    fence.load_disks()
    seen = set()
    for _ in range(3):
        window = fence.next_window()
        assert len(window) == BATCH_SIZE
        seen.update(d.name for d in window)
    assert seen == set(fence.disks)


def test_tri_mode_disk_uses_nvme(monkeypatch):
    vendors = {"/sys/block/sda/device": "NVMe", "/sys/block/sdb/device": "HGST"}
    monkeypatch.setattr(
        disks_module, "read_inquiry", lambda device: (vendors[device], "", "")
    )
    assert disks_module.pr_module("nvme0n1") is nvme
    assert disks_module.pr_module("sda") is nvme
    assert disks_module.pr_module("sdb") is scsi


class NoNewReservation(Drive):
    # Nobody holds the disk, and it refuses a new registration.
    def __init__(self):
        super().__init__()
        self.holder, self.keys = None, set()

    def register_new_key(self, fd, key):
        raise OSError("I/O error")


def run_one_pass(monkeypatch, fence):
    """Run one pass of the loop. Return True if the pass panics."""

    class OnePass(Exception):
        pass

    def stop(seconds):
        raise OnePass()

    monkeypatch.setattr(fence_module.time, "sleep", stop)
    try:
        fence.loop(5)
    except PanicExit:
        return True
    except OnePass:
        return False


def test_loop_restore_makes_one_attempt(monkeypatch):
    # The loop restores a lost reservation without a preempt, so it does not
    # need the retries for the race. One attempt is 3 reads. These are the read
    # of the loop, the read in take() and the read after it.
    drive = NoNewReservation()
    fence = make_fence(monkeypatch, {"sda": drive})
    fence.load_disks()
    fence.disks["sda"].curkey = ME << 32 | 4
    assert not run_one_pass(monkeypatch, fence)
    assert "sda" not in fence.disks and drive.read_count == 3, drive.read_count


def test_loop_does_not_take_back_a_disk(monkeypatch):
    # The other host preempted the key of this host, so the replace fails. The
    # first read of the loop shows no holder (a failed report or a race). The
    # loop must not preempt the other host.
    drive = Drive()
    drive.reads = [None]
    fence = make_fence(monkeypatch, {"sda": drive})
    fence.load_disks()
    fence.disks["sda"].curkey = ME << 32 | 4
    holder = drive.holder
    assert run_one_pass(monkeypatch, fence)
    assert drive.holder == holder, hex(drive.holder)


def released(ref):
    """
    Tell if the object of `ref` is freed within one second. A worker thread can
    keep its call for a short time after the future is done.
    """
    for _ in range(100):
        if ref() is None:
            return True
        threading.Event().wait(0.01)
    return False


def test_run_batch_does_not_keep_the_disks():
    # Without the cyclic garbage collector, a failed call must not keep the disks
    # of its batch, so that their files close.
    class Item:
        def __init__(self, name):
            self.name = name

    def work(item):
        if item.name == "bad":
            raise OSError("No such device")

    items = [Item("good"), Item("bad")]
    refs = [weakref.ref(item) for item in items]
    gc.disable()
    try:
        assert {item.name for item in run_batch(work, items)[1]} == {"bad"}
        del items
        assert all(released(ref) for ref in refs)
    finally:
        gc.enable()


def test_loop_does_not_keep_a_dropped_disk(monkeypatch):
    # The loop drops a disk that fails. Its file must close before the next key,
    # so that the disk gets its old name when it comes back.
    fence = make_fence(monkeypatch, {"sdz": BrokenDrive()})
    fence.load_disks()
    fence.disks["sdz"].curkey = ME << 32 | 4
    fence.disks["sdz"].file = open(os.devnull, "rb", buffering=0)
    dropped = weakref.ref(fence.disks["sdz"].file)
    seen = []

    class OnePass(Exception):
        pass

    def stop(seconds):
        seen.append(released(dropped))
        raise OnePass()

    monkeypatch.setattr(fence_module.time, "sleep", stop)
    gc.disable()
    try:
        with pytest.raises(OnePass):
            fence.loop(5)
    finally:
        gc.enable()
    assert "sdz" not in fence.disks and seen == [True], seen
