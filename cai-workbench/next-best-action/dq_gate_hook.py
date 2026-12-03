"""Load UC2 DQ gate from sibling data-contract-dq package."""

from __future__ import annotations

import os
import sys
from pathlib import Path


def require_uc2_contract() -> None:
    if os.environ.get("DQ_CONTRACT_GATE", "").strip().lower() not in (
        "1",
        "true",
        "yes",
    ):
        return
    root = Path(__file__).resolve().parents[1] / "data-contract-dq"
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from dq_gate import ContractGateError, require_contract_ok

    try:
        require_contract_ok("uc2", label="UC2")
    except ContractGateError as exc:
        raise RuntimeError(str(exc)) from exc