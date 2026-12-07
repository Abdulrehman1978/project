"""Run Alembic from code (`tributary db upgrade|check`), with the URL taken from Settings.

The URL is passed through `config.attributes`, not the ini option, so a password containing `%`
cannot break Alembic's config parsing.
"""

from __future__ import annotations

from alembic import command
from alembic.config import Config

from tributary.common.config import Settings

SCRIPT_LOCATION = "tributary.db:alembic"


def alembic_config(settings: Settings) -> Config:
    config = Config()
    config.set_main_option("script_location", SCRIPT_LOCATION)
    config.attributes["sqlalchemy_url"] = settings.sqlalchemy_url()
    return config


def upgrade(settings: Settings, revision: str = "head") -> None:
    command.upgrade(alembic_config(settings), revision)


def check(settings: Settings) -> None:
    """Raise if the database schema differs from tributary.db.models."""
    command.check(alembic_config(settings))
