"""Environment configuration for the data producer."""

import os
from pathlib import Path

from dotenv import load_dotenv


def load_environment() -> None:
    """Load the current directory's .env without overwriting existing variables."""
    path = os.getenv("DATA_PRODUCER_ENV_FILE")
    load_dotenv(dotenv_path=Path(path) if path else Path.cwd() / ".env", override=False)
