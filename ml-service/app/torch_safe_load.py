"""Single-owner safe `torch.load` helper for Tier 2 `.pt` checkpoints.

Historical pre-C13 full-fit `.pt` artifacts produced by `deployment_refit.py`
contain `np.str_` scalars in `metadata.deployment_fit.*` and `metadata.train_range`.
Per board#715 SPEC §3.1 (and tracked for removal in board#740 / SPEC §4.4),
this module is the ONLY place permitted to allowlist the exact 3 NumPy globals
required to read those existing full-fit `.pt` files under `weights_only=True`:

1. `numpy.core.multiarray.scalar`
2. `numpy.dtype`
3. `numpy.dtypes.StrDType`

Never add `weights_only=False` or widen `LEGACY_FULL_FIT_PT_SAFE_GLOBALS`.
NumPy major upgrade guard: `ml-service/tests/test_torch_safe_load_numpy_guard.py` (board#740).
"""
from __future__ import annotations

from typing import Any

import numpy as np

LEGACY_FULL_FIT_PT_SAFE_GLOBALS: tuple[Any, ...] = (
    np.core.multiarray.scalar,
    np.dtype,
    np.dtypes.StrDType,
)


def load_torch_checkpoint_safe(source: Any, *, map_location: Any = "cpu") -> Any:
    """Load a Tier 2 `.pt` checkpoint strictly with `weights_only=True`."""
    import torch

    with torch.serialization.safe_globals(list(LEGACY_FULL_FIT_PT_SAFE_GLOBALS)):
        return torch.load(source, map_location=map_location, weights_only=True)
