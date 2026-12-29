"""Access to single functions of run.sh, whose main part needs root and Linux namespaces."""
from __future__ import annotations

import pathlib


RUN_SH = pathlib.Path(__file__).parents[1] / "run.sh"


def run_sh_functions(*names: str) -> str:
    """Shell source with the option defaults of run.sh and the definitions of these functions."""
    script = RUN_SH.read_text(encoding="utf-8")
    source = [script[script.index('case_name=""\n') : script.index("usage() {\n")]]
    for name in names:
        start = script.index(f"\n{name}() {{\n") + 1
        source.append(script[start : script.index("\n}\n", start) + 3])
    return "".join(source)
