"""Утилиты для настройки логирования сервисов."""

import logging
import sys
from datetime import datetime


def setup_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """Создаёт и настраивает логгер с русскоязычным форматированием.

    Args:
        name: имя логгера (обычно имя класса или модуля)
        level: уровень логирования

    Returns:
        Настроенный логгер
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(level)
        formatter = logging.Formatter(
            fmt="%(asctime)s | %(name)-20s | %(levelname)-8s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    logger.propagate = False
    return logger


def log_separator(logger: logging.Logger, title: str = "") -> None:
    """Выводит разделитель в лог для визуального структурирования.

    Args:
        logger: логгер, в который выводится разделитель
        title: необязательный заголовок, отображаемый между линиями разделителя
    """
    line = "=" * 60
    if title:
        logger.info(f"{line}")
        logger.info(f"  {title}")
        logger.info(f"{line}")
    else:
        logger.info(line)
