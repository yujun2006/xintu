"""
Project Configuration
"""

from pathlib import Path
from dataclasses import dataclass
from typing import Dict, Any, Optional
import yaml


@dataclass
class DataConfig:
    """Data processing configuration."""

    raw_dir: str = "data/raw"
    processed_dir: str = "data/processed"
    interim_dir: str = "data/interim"
    external_dir: str = "data/external"

    # Column definitions
    columns: Dict[str, str] = None

    def __post_init__(self):
        if self.columns is None:
            self.columns = {
                "id": "int64",
                "name": "str",
                "category": "str",
                "value": "float64",
                "date": "date",
                "score": "float64",
            }


@dataclass
class LoaderConfig:
    """CSV loader configuration."""

    # Chunk size for large files (in rows)
    chunk_size: int = 100_000

    # Encoding detection
    encodings: tuple = ("utf-8", "gbk", "latin-1", "cp1252")

    # Error handling
    on_bad_lines: str = "warn"  # 'error', 'warn', 'skip'

    # Memory optimization
    low_memory: bool = False

    # Parallel processing (Polars)
    n_threads: Optional[int] = None


@dataclass
class LogConfig:
    """Logging configuration."""

    log_dir: str = "logs"
    log_level: str = "INFO"
    log_format: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
    console_output: bool = True
    file_output: bool = True


@dataclass
class ProjectConfig:
    """Main project configuration."""

    data: DataConfig = None
    loader: LoaderConfig = None
    logging: LogConfig = None

    def __post_init__(self):
        if self.data is None:
            self.data = DataConfig()
        if self.loader is None:
            self.loader = LoaderConfig()
        if self.logging is None:
            self.logging = LogConfig()


def load_config(config_path: Optional[str] = None) -> ProjectConfig:
    """
    Load configuration from YAML file or return default config.

    Args:
        config_path: Path to YAML configuration file

    Returns:
        ProjectConfig instance
    """
    if config_path and Path(config_path).exists():
        with open(config_path, "r", encoding="utf-8") as f:
            config_dict = yaml.safe_load(f)

        # Create config objects from dict
        data_config = DataConfig(**config_dict.get("data", {}))
        loader_config = LoaderConfig(**config_dict.get("loader", {}))
        log_config = LogConfig(**config_dict.get("logging", {}))

        return ProjectConfig(data=data_config, loader=loader_config, logging=log_config)

    return ProjectConfig()


# Default configuration instance
DEFAULT_CONFIG = ProjectConfig()
