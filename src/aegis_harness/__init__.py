"""AegisHarness agent runtime."""

import sys
from pathlib import Path

_pkg_parents = Path(__file__).resolve().parents
_candidates = [Path.cwd()]
if len(_pkg_parents) > 2:
    _candidates.append(_pkg_parents[2])

for _candidate in _candidates:
    if (_candidate / "demos").is_dir() and str(_candidate) not in sys.path:
        sys.path.append(str(_candidate))
