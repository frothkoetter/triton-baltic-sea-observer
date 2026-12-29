import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ops_documents import iter_ops_documents


def test_socmint_unique_per_timestamp_not_scenario_only():
    rows = [
        {
            "tweet": "alpha",
            "user_username": "u1",
            "ts": "2025-11-01T10:00:00Z",
            "scenario_id": "SCEN-A",
            "latitude": 54.0,
            "longitude": 12.0,
        },
        {
            "tweet": "beta",
            "user_username": "u1",
            "ts": "2025-11-01T11:00:00Z",
            "scenario_id": "SCEN-A",
            "latitude": 54.1,
            "longitude": 12.1,
        },
    ]
    docs = list(iter_ops_documents([], rows))
    ids = [d["document_id"] for d in docs]
    assert len(ids) == 2
    assert ids[0] != ids[1]


def test_surveillance_includes_dtg_in_id():
    surv = [
        {
            "message_id": "MSG/001",
            "message_dtg": "151200ZNOV25",
            "message_subject": "SITREP",
            "message_text": "body one",
            "message_from": "FGS A",
            "message_to": "HQ",
            "message_timestamp": None,
            "message_latitude": 55.0,
            "message_longitude": 13.0,
            "report_class": "SITREP",
        },
        {
            "message_id": "MSG/001",
            "message_dtg": "161200ZNOV25",
            "message_subject": "SITREP",
            "message_text": "body two",
            "message_from": "FGS A",
            "message_to": "HQ",
            "message_timestamp": None,
            "message_latitude": 55.0,
            "message_longitude": 13.0,
            "report_class": "SITREP",
        },
    ]
    docs = list(iter_ops_documents(surv, []))
    assert docs[0]["document_id"] != docs[1]["document_id"]


def test_socmint_same_batch_timestamp_different_text():
    """NiFi uses one ts per flowfile; scenario repeats within the batch."""
    shared_ts = "2025-11-01T10:00:00.123456+00:00"
    rows = [
        {
            "tweet": "first post",
            "user_username": "shipwatcher",
            "ts": shared_ts,
            "scenario_id": "baltiysk_ad_geoloc",
            "latitude": 54.0,
            "longitude": 12.0,
        },
        {
            "tweet": "second post same batch",
            "user_username": "shipwatcher",
            "ts": shared_ts,
            "scenario_id": "baltiysk_ad_geoloc",
            "latitude": 54.0,
            "longitude": 12.0,
        },
    ]
    ids = [d["document_id"] for d in iter_ops_documents([], rows)]
    assert len(ids) == 2
    assert ids[0] != ids[1]


if __name__ == "__main__":
    test_socmint_unique_per_timestamp_not_scenario_only()
    test_surveillance_includes_dtg_in_id()
    test_socmint_same_batch_timestamp_different_text()
    print("ok")