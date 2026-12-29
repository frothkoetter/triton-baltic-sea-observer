import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from security_labeling import (
    infer_released_to,
    infer_security_level,
    infer_surveillance_security_level,
    label_document,
)


def test_default_unclass():
    lab = label_document("Shadow fleet sighted near Bornholm harbour.")
    assert lab.security_level == 1
    assert lab.released_to == "NATO_UNCLASSIFIED_TRAINING"
    assert "triton_ops_read" in lab.ranger_role


def test_secret_marker():
    level = infer_security_level("Report BODY NATO SECRET vessel movement.")
    assert level == 4
    released = infer_released_to("NATO SECRET", level)
    assert "SECRET" in released


def test_rel_to_fvey():
    lab = label_document("Summary — REL TO FVEY only.")
    assert lab.security_level == 1
    assert "FVEY" in lab.released_to


def test_restricted_cui():
    level = infer_security_level("Annex CUI maritime policing guidance.")
    assert level == 2


def test_surveillance_posrep_minimum_level_2():
    lab = label_document(
        "POSITION REPORT (POSREP)\nPOSREP EX BALTOPS: FGS Bayern at reported position.",
        source_type="surveillance",
        report_class="POSREP",
    )
    assert lab.security_level == 2


def test_surveillance_sitrep_level_3():
    lab = label_document(
        "SITUATION REPORT (SITREP)\nObserved fishing cluster. Assessment: routine.",
        source_type="surveillance",
        report_class="SITREP",
    )
    assert lab.security_level >= 3


def test_surveillance_frago_level_4():
    lab = label_document(
        "FRAGMENTARY ORDER (FRAGO)\nFRAGO EX OPEN GUARDIAN / TF DIR: conduct patrol.",
        source_type="surveillance",
        report_class="FRAGO",
    )
    assert lab.security_level >= 4


def test_surveillance_submarine_bump():
    level = infer_surveillance_security_level(
        "SITREP: submarine contact (sonar) bearing 045.",
        report_class="SITREP",
    )
    assert level >= 5


def test_socmint_stays_unclass_without_marking():
    lab = label_document("Routine ferry traffic in Fehmarn Belt.", source_type="socmint")
    assert lab.security_level == 1


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
    print("ok")