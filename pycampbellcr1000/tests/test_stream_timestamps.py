"""Collect data retains the original NSec timestamp for streaming clients."""

import struct

import pytest

from ..pakbus import PakBus
from .test_1_pakbus import FakeLink


def test_event_records_keep_equal_and_backwards_nanosecond_timestamps():
    bus = PakBus(FakeLink())
    table = [{'Header': {'TableName': b'T', 'TblInterval': (0, 0)},
              'Fields': [{'FieldName': b'v', 'FieldType': 'UInt2', 'Dimension': 1}]}]
    raw = struct.pack('>HIH', 1, 7, 3)
    raw += b''.join(struct.pack('>iiH', sec, ns, value) for sec, ns, value in [
        (20, 200000001, 1), (20, 200000001, 2), (19, 900000002, 3)])
    fragments, more = bus.parse_collectdata(raw + b'\x00', table)
    records = fragments[0]['RecFrag']
    assert [r['RecNbr'] for r in records] == [7, 8, 9]
    assert [r['TimeOfRecNSec'] for r in records] == [
        (20, 200000001), (20, 200000001), (19, 900000002)]
    assert not more


def test_interval_timestamps_normalize_nanosecond_rollover():
    bus = PakBus(FakeLink())
    table = [{'Header': {'TableName': b'T', 'TblInterval': (0, 200000000)},
              'Fields': [{'FieldName': b'v', 'FieldType': 'UInt2', 'Dimension': 1}]}]
    raw = struct.pack('>HIHiiHHH', 1, 5, 3, 10, 800000001, 1, 2, 3) + b'\x00'
    fragments, more = bus.parse_collectdata(raw, table)
    assert [r['TimeOfRecNSec'] for r in fragments[0]['RecFrag']] == [
        (10, 800000001), (11, 1), (11, 200000001)]
    assert not more


def test_assemble_fragments_requires_exact_contiguous_record():
    bus = PakBus(FakeLink())
    table = [{'Header': {'TableName': b'T', 'TblInterval': (0, 0), 'TimeType': 14},
              'Fields': [{'FieldName': b'v', 'FieldType': 'UInt2', 'Dimension': 1}]}]
    data = struct.pack('>iiH', 25, 123456789, 42)
    record = bus.parse_fragmented_record(table, 1, 123, [(0, data[:3]), (3, data[3:])])
    assert record['RecNbr'] == 123
    assert record['TimeOfRecNSec'] == (25, 123456789)
    assert record['Fields'] == {b'v': 42}
    for fragments in ([(0, data[:3])], [(0, data[:3]), (4, data[3:])],
                      [(0, data[:3]), (2, data[3:])], [(0, data + b'x')],
                      [(0, b'')]):
        with pytest.raises(ValueError):
            bus.parse_fragmented_record(table, 1, 123, fragments)
    table[0]['Header']['TimeType'] = 99
    with pytest.raises(ValueError, match='time type'):
        bus.parse_fragmented_record(table, 1, 123, [(0, data)])


def test_collectdata_rejects_truncated_fixed_length_fields():
    bus = PakBus(FakeLink())
    table = [{'Header': {'TableName': b'T', 'TblInterval': (0, 0), 'TimeType': 14},
              'Fields': [{'FieldName': b'v', 'FieldType': 'ASCII', 'Dimension': 4}]}]
    raw = struct.pack('>HIHii', 1, 8, 1, 25, 1) + b'A\x00'
    with pytest.raises(ValueError):
        bus.parse_collectdata(raw, table)


@pytest.mark.parametrize('time_type,timestamp,expected', [
    (12, struct.pack('>i', 25), (25, 0)),
    (13, (2512).to_bytes(6, 'big'), (25, 120000000)),
    (14, struct.pack('>ii', 25, 123456789), (25, 123456789)),
])
def test_record_time_types_and_fragments(time_type, timestamp, expected):
    bus = PakBus(FakeLink())
    table = [{'Header': {'TableName': b'T', 'TblInterval': (0, 0), 'TimeType': time_type},
              'Fields': [{'FieldName': b'v', 'FieldType': 'UInt2', 'Dimension': 1}]}]
    data = timestamp + struct.pack('>H', 42)
    record = bus.parse_fragmented_record(table, 1, 123, [(0, data[:3]), (3, data[3:])])
    assert record['TimeOfRecNSec'] == expected
    assert record['Fields'] == {b'v': 42}
