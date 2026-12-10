"""Remove expired, stale, and non-Gupy rows from Neon without running the pipeline."""

import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.sync_to_neon import get_engine, purge_stale_jobs

logger = logging.getLogger(__name__)


def main() -> int:
    engine = get_engine()
    removed = purge_stale_jobs(engine)
    logger.info("Purge concluído: %s vaga(s) removida(s) do Neon.", removed)
    return removed


if __name__ == "__main__":
    main()
