# Run: python3 tests/test_fence.py (or pytest). No hardware: libsgio and nvme are stubbed.
import logging
import os
import sys
import types

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
for name in ('libsgio', 'nvme'):
    sys.modules.setdefault(name, types.ModuleType(name))
sys.modules['libsgio'].SCSIErrorException = type('SCSIErrorException', (Exception,), {})
sys.modules['libsgio'].SCSI_OPCODES = types.SimpleNamespace(RESERVATION_CONFLICT=0x18)
sys.modules['libsgio'].SCSIDevice = object
sys.modules['nvme'].NvmeDevice = object

from fenced.disks import Disk  # noqa: E402
from fenced.exceptions import PanicExit  # noqa: E402
from fenced import fence as fence_module  # noqa: E402
from fenced.fence import ExitCode, Fence  # noqa: E402

logging.disable(logging.CRITICAL)
ME, OTHER = 0x3bca1db4, 0xa3bd2f53


class Drive:
    """
    Reservation state of one disk. While the other host is the holder, it
    replaces its key right after we read the reservation (its fenced loop),
    `rotations` times. If `strict` is False, a preempt that names a key that
    is not registered completes with success and changes nothing (as the
    WUS5EC1C1ESP7Y4 with firmware RC910001 does). If `strict` is True, it
    fails with a reservation conflict. The values in `reads` are returned
    first, one for each read of the reservation. Read number `fail_read`
    fails.
    """
    def __init__(self, rotations=0, strict=False):
        self.holder = OTHER << 32 | 0x8a23
        self.keys = {self.holder}
        self.rotations = rotations
        self.strict = strict
        self.reads = []
        self.fail_read = None
        self.read_count = 0

    def read_reservation(self):
        self.read_count += 1
        if self.read_count == self.fail_read:
            raise OSError('read failed')
        if self.reads:
            return {'reservation': self.reads.pop(0)}
        res = {'reservation': self.holder}
        if self.rotations and self.holder >> 32 == OTHER:
            self.rotations -= 1
            self.update_key(self.holder, self.holder + 1)
        return res

    def read_keys(self):
        return {'keys': list(self.keys)}

    def register_ignore_key(self, key):
        self.keys = {k for k in self.keys if k >> 32 != key >> 32} | {key}

    def preempt_key(self, pr_key, cur_key):  # fenced: preempt_key(holder that it read, its new key)
        if pr_key not in self.keys:
            if self.strict:
                raise OSError('Reservation Conflict')
            return
        self.keys.discard(pr_key)
        if pr_key == self.holder:
            self.holder = cur_key

    def update_key(self, cur_key, new_key):
        if cur_key not in self.keys:
            raise OSError('Reservation Conflict')
        self.keys.discard(cur_key)
        self.keys.add(new_key)
        if self.holder == cur_key:
            self.holder = new_key


class BrokenDrive:
    def __getattr__(self, name):
        def fail(*args):
            raise OSError('I/O error')
        return fail


def make_fence(drives):
    fence = Fence(0, (), False)
    fence.get_hostid = lambda: ME
    fence.hostid = ME

    def load_disks():
        fence._disks.clear()
        for name, drive in drives.items():
            d = Disk.__new__(Disk)
            d.fence, d.name, d.log_info, d.curkey, d.foreign_holder, d.disk = fence, name, None, None, None, drive
            fence._disks.add(d)
        remote_keys = {k for drv in drives.values() if isinstance(drv, Drive) for k in drv.keys if k >> 32 != ME}
        return remote_keys

    fence.load_disks = load_disks
    return fence


def healthy(count):
    return {f'sd{i}': Drive() for i in range(count)}


def exit_code(func):
    try:
        func()
    except SystemExit as e:
        return e.code
    return 0


def test_key_changes_between_read_and_preempt():
    drive = Drive(rotations=1)
    make_fence({'sda': drive}).init(True)
    assert drive.holder == ME << 32 | drive.holder & 0xffffffff, hex(drive.holder)


def test_preempt_conflict_is_retried():
    drive = Drive(rotations=1, strict=True)
    make_fence({'sda': drive}).init(True)
    assert drive.holder >> 32 == ME, hex(drive.holder)


def test_other_host_keeps_the_disk():
    fence = make_fence({**healthy(19), 'sdz': Drive(rotations=99)})
    assert exit_code(lambda: fence.init(True)) == ExitCode.RESERVATION_HELD.value[0]


def test_forced_start_drops_a_dead_disk():
    # A dead disk must not stop a forced takeover. The 10% rule applies.
    fence = make_fence({**healthy(19), 'sdz': BrokenDrive()})
    fence.init(True)
    assert 'sdz' not in fence._disks and len(fence._disks) == 19


def test_one_failed_read_does_not_fail_the_disk():
    # The read after the takeover (read 2) fails. The next try finds this host as the holder.
    drive = Drive()
    drive.fail_read = 2
    fence = make_fence({**healthy(19), 'sdz': drive})
    fence.init(True)
    assert 'sdz' in fence._disks and drive.holder >> 32 == ME, hex(drive.holder)


def test_reload_does_not_take_back_a_disk():
    # This host held the disk. The other host took it, and a reload came
    # before the loop found it. The reload must panic and not preempt.
    drive = Drive()
    fence = make_fence({'sda': drive})
    fence.load_disks()
    holder = drive.holder
    try:
        fence.init(True, reload=True)
    except PanicExit:
        pass
    else:
        raise AssertionError('reload did not panic')
    assert drive.holder == holder, hex(drive.holder)


def test_reload_takes_a_new_disk():
    # A disk added after a takeover can still have the reservation of the old host.
    drive = Drive()
    make_fence({'sda': drive}).init(True, reload=True)
    assert drive.holder >> 32 == ME, hex(drive.holder)


def test_load_disks_when_first_disk_fails():
    class OneBadDisk(Disk):
        def __init__(self, fence, name, log_info=None):
            if name == 'sda':
                raise OSError('cannot open')
            self.name = name

        def get_keys(self):
            return None, set()

    fence = Fence(0, (), False)
    impl, disk = fence_module.load_disks_impl, fence_module.Disk
    fence_module.load_disks_impl = lambda exclude, use_zpools: {'sda': 'sda', 'sdb': 'sdb'}
    fence_module.Disk = OneBadDisk
    try:
        fence.load_disks()
    finally:
        fence_module.load_disks_impl, fence_module.Disk = impl, disk
    assert list(fence._disks) == ['sdb'], list(fence._disks)


def loop_panics(fence):
    def one_pass(seconds):
        raise AssertionError('loop() did not panic')

    sleep, fence_module.time.sleep = fence_module.time.sleep, one_pass
    try:
        fence.loop(5)
    except PanicExit:
        return True
    finally:
        fence_module.time.sleep = sleep


def test_loop_does_not_take_back_a_disk():
    # The other host preempted the key of this host, so the replace fails. The
    # first read of the loop shows no holder (a failed report or a race). The
    # loop must not preempt the other host.
    drive = Drive()
    drive.reads = [None]
    fence = make_fence({'sda': drive})
    fence.load_disks()
    fence._disks['sda'].curkey = ME << 32 | 4
    holder = drive.holder
    assert loop_panics(fence)
    assert drive.holder == holder, hex(drive.holder)


if __name__ == '__main__':
    for name, test in list(globals().items()):
        if name.startswith('test_'):
            test()
            print('ok', name)
