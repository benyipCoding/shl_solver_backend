"""Debug starter overlays for sets that do not already include them inline."""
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
