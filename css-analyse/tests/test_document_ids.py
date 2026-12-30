import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ops_documents import iter_ops_documents


def _socmint_row(tweet: str, **extra):
    base = {
        "tweet": tweet,
        "user_username": "shipwatcher",
        "ts": "2025-11-01T10:00:00+00:00",
        "scenario_id": "baltiysk_ad_geoloc",
        "latitude": 54.0,
        "longitude": 12.0,
        "platform": "x",
        "intel_category": "kinetic",
        "trust_tag": "UNVERIFIED_SOCMINT",
        "disinformation_flag": False,
        "metrics_retweets": 10,
        "metrics_likes": 20,
        "metrics_replies": 1,
        "verification_notes": "note-a",
    }
    base.update(extra)
    return base


def test_socmint_same_tweet_text_different_metrics_unique():
    shared_ts = "2025-11-01T10:00:00.123456+00:00"
    rows = [
        _socmint_row("identical template tweet", ts=shared_ts, metrics_retweets=1),
        _socmint_row("identical template tweet", ts=shared_ts, metrics_retweets=999),
    ]
    ids = [d["document_id"] for d in iter_ops_documents([], rows)]
    assert len(ids) == 2
    assert ids[0] != ids[1]


def test_identical_rows_get_suffix_disambiguator():
    row = _socmint_row("same", metrics_retweets=5)
    ids = [d["document_id"] for d in iter_ops_documents([], [row, copy.deepcopy(row)])]
    assert ids[0] != ids[1]
    assert ids[1].endswith("~2")


if __name__ == "__main__":
    test_socmint_same_tweet_text_different_metrics_unique()
    test_identical_rows_get_suffix_disambiguator()
    print("ok")