"""Project logging configuration."""

import logging
from pathlib import Path

from src.config import LOG_DIR


def configure_logging(log_file: Path = LOG_DIR / "cityride.log") -> logging.Logger:
    """Configure and return the application logger."""
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("cityride")
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if not logger.handlers:
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        console = logging.StreamHandler()
        console.setFormatter(formatter)
        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(console)
        logger.addHandler(file_handler)
    return logger

