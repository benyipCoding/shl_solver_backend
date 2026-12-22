"""Registry aggregating Debug & Modify starter-code overlays for all 48 Karat seed sets."""
from __future__ import annotations

from typing import Any

from app.services.karat.seed_debug_backend import DEBUG_VARIANTS_BACKEND
from app.services.karat.seed_debug_devops import DEBUG_VARIANTS_DEVOPS
from app.services.karat.seed_debug_extended import DEBUG_VARIANTS_EXTENDED
from app.services.karat.seed_debug_frontend import DEBUG_VARIANTS_FRONTEND

SEED_DEBUG_VARIANTS: dict[str, dict[int, dict[str, Any]]] = {
    **DEBUG_VARIANTS_BACKEND,
    **DEBUG_VARIANTS_FRONTEND,
    **DEBUG_VARIANTS_DEVOPS,
    **DEBUG_VARIANTS_EXTENDED,
}
