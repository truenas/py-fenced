# Run: python3 tests/test_fence.py (or pytest). No hardware: libsgio and nvme are stubbed.
import logging
import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for name in ("libsgio", "nvme"):
    sys.modules.setdefault(name, types.ModuleType(name))
sys.modules["libsgio"].SCSIErrorException = type("SCSIErrorException", (Exception,), {})
sys.modules["libsgio"].SCSI_OPCODES = types.SimpleNamespace(RESERVATION_CONFLICT=0x18)
sys.modules["libsgio"].SCSIDevice = object
sys.modules["nvme"].NvmeDevice = object

from fenced import fence as fence_module  # noqa: E402
from fenced.disks import Disk  # noqa: E402
from fenced.exceptions import PanicExit  # noqa: E402
from fenced.fence import ExitCode, Fence  # noqa: E402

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

    def read_reservation(self):
        self.read_count += 1
        if self.read_count in self.fail_reads:
            raise OSError("read failed")
        if self.reads:
            return {"reservation": self.reads.pop(0)}
        res = {"reservation": self.holder}
        if self.rotations and self.holder >> 32 == OTHER:
            self.rotations -= 1
            self.update_key(self.holder, self.holder + 1)
        return res

    def read_keys(self):
        return {"keys": list(self.keys)}

    def register_ignore_key(self, key):
        self.keys = {k for k in self.keys if k >> 32 != key >> 32} | {key}

    def preempt_key(
        self, pr_key, cur_key
    ):  # fenced: preempt_key(holder that it read, its new key)
        if pr_key not in self.keys:
            if self.strict:
                raise OSError("Reservation Conflict")
            return
        self.keys.discard(pr_key)
        if pr_key == self.holder:
            self.holder = cur_key

    def update_key(self, cur_key, new_key):
        if cur_key not in self.keys:
            raise OSError("Reservation Conflict")
        self.keys.discard(cur_key)
        self.keys.add(new_key)
        if self.holder == cur_key:
            self.holder = new_key


class BrokenDrive:
    def __getattr__(self, name):
        def fail(*args):
            raise OSError("I/O error")

        return fail


def make_fence(drives, wwids=None):
    fence = Fence(0, (), False)
    fence.get_hostid = lambda: ME
    fence.hostid = ME

    def load_disks():
        fence._disks.clear()
        for name, drive in drives.items():
            d = Disk.__new__(Disk)
            d.fence, d.name, d.log_info, d.curkey, d.foreign_holder, d.disk = (
                fence,
                name,
                None,
                None,
                None,
                drive,
            )
            d.wwid = (wwids or {}).get(name, f"wwid-{name}")
            fence._disks.add(d)
        remote_keys = {
            k
            for drv in drives.values()
            if isinstance(drv, Drive)
            for k in drv.keys
            if k >> 32 != ME
        }
        return remote_keys

    fence.load_disks = load_disks
    return fence


def healthy(count):
    return {f"sd{i}": Drive() for i in range(count)}


def exit_code(func):
    try:
        func()
    except SystemExit as e:
        return e.code
    return 0


def test_key_changes_between_read_and_preempt():
    drive = Drive(rotations=1)
    make_fence({"sda": drive}).init(True)
    assert drive.holder == ME << 32 | drive.holder & 0xFFFFFFFF, hex(drive.holder)


def test_preempt_conflict_is_retried():
    drive = Drive(rotations=1, strict=True)
    make_fence({"sda": drive}).init(True)
    assert drive.holder >> 32 == ME, hex(drive.holder)


def test_other_host_keeps_the_disk():
    fence = make_fence({**healthy(19), "sdz": Drive(rotations=99)})
    assert exit_code(lambda: fence.init(True)) == ExitCode.RESERVATION_HELD.value[0]


def test_forced_start_drops_a_dead_disk():
    # A dead disk must not stop a forced takeover. The 10% rule applies.
    fence = make_fence({**healthy(19), "sdz": BrokenDrive()})
    fence.init(True)
    assert "sdz" not in fence._disks and len(fence._disks) == 19


def test_one_failed_read_does_not_fail_the_disk():
    # The read after the takeover (read 2) fails. The next try finds this host as the holder.
    drive = Drive()
    drive.fail_reads = {2}
    fence = make_fence({**healthy(19), "sdz": drive})
    fence.init(True)
    assert "sdz" in fence._disks and drive.holder >> 32 == ME, hex(drive.holder)


def take_over(drive):
    # The other host preempts this host: it holds the disk, and the key of this host is gone.
    drive.holder = OTHER << 32 | 0x9000
    drive.keys = {drive.holder}


def reload_panics(fence):
    try:
        fence.init(True, reload=True)
    except PanicExit:
        return True
    return False


def test_old_holder_does_not_outlive_a_failed_read():
    # Try 1 meets the race and reads the other host. Try 2 takes the disk, but
    # the reads from then on fail. The holder is unknown, so this is an
    # ordinary failure, not code 8.
    drive = Drive(rotations=1)
    drive.fail_reads = {4, 5, 6}
    fence = make_fence({**healthy(19), "sdz": drive})
    assert exit_code(lambda: fence.init(True)) == 0
    assert "sdz" not in fence._disks


def test_reload_does_not_take_back_a_disk():
    # This host held the disk. The other host took it, and a reload came
    # before the loop found it. The reload must panic and not preempt.
    drive = Drive()
    fence = make_fence({"sda": drive})
    fence.init(True)
    take_over(drive)
    holder = drive.holder
    assert reload_panics(fence)
    assert drive.holder == holder, hex(drive.holder)


def test_reload_ignores_a_new_disk_that_another_host_holds():
    # A disk added after the start that another host keeps is an ordinary
    # failure. It must not panic the active controller.
    drives = healthy(19)
    fence = make_fence(drives)
    fence.init(True)
    drives["sdz"] = Drive(rotations=99)
    assert not reload_panics(fence)
    assert "sdz" not in fence._disks and len(fence._disks) == 19


def test_held_disks_follow_the_wwid():
    # The held disk comes back as sdb, and a different disk now has its old
    # name sda. The held disk must not be taken back, and the new one is taken.
    held, new = Drive(), Drive()
    drives, wwids = {"sda": held}, {"sda": "naa.held"}
    fence = make_fence(drives, wwids)
    fence.init(True)
    take_over(held)
    drives.clear()
    drives.update({"sdb": held, "sda": new})
    wwids.update({"sdb": "naa.held", "sda": "naa.new"})
    assert reload_panics(fence)
    assert held.holder >> 32 == OTHER and new.holder >> 32 == ME


def test_dropped_disk_stays_held():
    # The loop dropped the disk from its list, and then the other host took
    # it. A reload must not take it back.
    drive = Drive()
    fence = make_fence({"sda": drive})
    fence.init(True)
    fence._disks.remove(fence._disks["sda"])
    take_over(drive)
    assert reload_panics(fence)
    assert drive.holder >> 32 == OTHER


def test_reload_takes_a_new_disk():
    # A disk added after a takeover can still have the reservation of the old host.
    drive = Drive()
    make_fence({"sda": drive}).init(True, reload=True)
    assert drive.holder >> 32 == ME, hex(drive.holder)


def test_load_disks_when_first_disk_fails():
    class OneBadDisk(Disk):
        def __init__(self, fence, name, log_info=None):
            if name == "sda":
                raise OSError("cannot open")
            self.name = name

        def get_keys(self):
            return None, set()

    fence = Fence(0, (), False)
    impl, disk = fence_module.load_disks_impl, fence_module.Disk
    fence_module.load_disks_impl = lambda exclude, use_zpools: {
        "sda": "sda",
        "sdb": "sdb",
    }
    fence_module.Disk = OneBadDisk
    try:
        fence.load_disks()
    finally:
        fence_module.load_disks_impl, fence_module.Disk = impl, disk
    assert list(fence._disks) == ["sdb"], list(fence._disks)


def loop_panics(fence):
    def one_pass(seconds):
        raise AssertionError("loop() did not panic")

    sleep, fence_module.time.sleep = fence_module.time.sleep, one_pass
    try:
        fence.loop(5)
    except PanicExit:
        return True
    finally:
        fence_module.time.sleep = sleep


class NoNewReservation(Drive):
    # Nobody holds the disk, and it refuses a new registration.
    def __init__(self):
        super().__init__()
        self.holder, self.keys = None, set()

    def register_new_key(self, key):
        raise OSError("I/O error")


def run_one_pass(fence):
    class OnePass(Exception):
        pass

    def stop(seconds):
        raise OnePass()

    sleep, fence_module.time.sleep = fence_module.time.sleep, stop
    try:
        fence.loop(5)
    except OnePass:
        pass
    finally:
        fence_module.time.sleep = sleep


def test_loop_restore_makes_one_attempt():
    # The loop restores a lost reservation without a preempt, so it does not
    # need the retries for the race. One attempt is 3 reads: the read of the
    # loop, the read in _reset_keys() and the read after it.
    drive = NoNewReservation()
    fence = make_fence({"sda": drive})
    fence.load_disks()
    fence._disks["sda"].curkey = ME << 32 | 4
    run_one_pass(fence)
    assert "sda" not in fence._disks and drive.read_count == 3, drive.read_count


def test_loop_does_not_take_back_a_disk():
    # The other host preempted the key of this host, so the replace fails. The
    # first read of the loop shows no holder (a failed report or a race). The
    # loop must not preempt the other host.
    drive = Drive()
    drive.reads = [None]
    fence = make_fence({"sda": drive})
    fence.load_disks()
    fence._disks["sda"].curkey = ME << 32 | 4
    holder = drive.holder
    assert loop_panics(fence)
    assert drive.holder == holder, hex(drive.holder)


if __name__ == "__main__":
    for name, test in list(globals().items()):
        if name.startswith("test_"):
            test()
            print("ok", name)
