"""Strip ipykernel argv when CML jobs are run from notebook cells."""

from __future__ import annotations

import sys


def filter_kernel_argv(argv: list[str] | None = None) -> list[str]:
    """Remove Jupyter/CML ``-f kernel-….json`` tokens (not real script arguments)."""
    raw = list(argv if argv is not None else sys.argv[1:])
    cleaned: list[str] = []
    skip_next = False
    for arg in raw:
        if skip_next:
            skip_next = False
            continue
        if arg in ("-f", "--f"):
            skip_next = True
            continue
        if "kernel-" in arg and arg.endswith(".json"):
            continue
        cleaned.append(arg)
    return cleaned