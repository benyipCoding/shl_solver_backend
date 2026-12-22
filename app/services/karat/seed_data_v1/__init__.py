"""Versioned data track used by both the seed registry and Alembic.

Keep this release self-contained. Add future packs separately so the data
migration can run on a fresh installation without loading the service layer.
"""

from .python import PYTHON_SETS
from .sql import SQL_SETS

DATA_SEED_SETS = SQL_SETS + PYTHON_SETS
