"""The target: a Hardcharger server, loaded through ADBC bulk ingest."""

from ..config import HardchargerTarget as HardchargerConfig
from ..config import SnowflakeTarget as SnowflakeConfig
from .hardcharger import HardchargerTarget
from .snowflake import SnowflakeTarget


def make_target(config: HardchargerConfig | SnowflakeConfig):
    if isinstance(config, SnowflakeConfig):
        return SnowflakeTarget(config=config)
    return HardchargerTarget(config=config)

__all__ = ["HardchargerTarget", "make_target"]
