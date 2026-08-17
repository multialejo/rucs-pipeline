import os
import socket
import sys
from pathlib import Path

import pytest
from dotenv import load_dotenv

sys.path.insert(0, str(Path(__file__).resolve().parent))

load_dotenv()
os.environ.setdefault("FIRESTORE_EMULATOR_HOST", "localhost:8080")


def _emulator_reachable() -> bool:
    try:
        with socket.create_connection(("localhost", 8080), timeout=1):
            return True
    except OSError:
        return False


@pytest.fixture
def emulator_available():
    """Skips the test when the Firestore emulator is not running."""
    if not _emulator_reachable():
        pytest.skip("Firestore emulator not reachable at localhost:8080")
    return True
