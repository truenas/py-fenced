import pytest

from fenced.main import parse_ed


@pytest.mark.parametrize(
    "exclude,expected",
    [
        ("sda,", ("sda",)),
        ("", ()),
        ("sda,sdb", ("sda", "sdb")),
        ("sda, sdb", ("sda", "sdb")),
        ("sda,sdb      sdc", ("sda", "sdb", "sdc")),
        ("sda sdb sdc", ("sda", "sdb", "sdc")),
        ("sda     sdb  sdc", ("sda", "sdb", "sdc")),
    ],
)
def test_parse_ed(exclude, expected):
    assert parse_ed(exclude) == expected
