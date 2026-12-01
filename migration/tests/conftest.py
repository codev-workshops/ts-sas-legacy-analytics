import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

GOLDEN = Path(os.environ.get("GOLDEN_ROOT", "/data/sas/golden"))


@pytest.fixture(scope="session")
def settings():
    from migration.config.settings import load_settings
    return load_settings()


@pytest.fixture(scope="session")
def spark(settings):
    from migration.config.spark import get_spark
    s = get_spark(settings, "pytest")
    yield s


@pytest.fixture(scope="session")
def golden():
    if not GOLDEN.is_dir():
        pytest.skip(f"golden directory {GOLDEN} missing (run the Docker harness)")
    return GOLDEN
