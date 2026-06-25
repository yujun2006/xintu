"""
CSV Data Loader Module

Provides robust CSV loading capabilities with support for:
- Multiple backends (Polars, Pandas)
- Chunked reading for large files
- Automatic encoding detection
- Error handling and logging
- Memory optimization via explicit dtypes
"""

import logging
from pathlib import Path
from typing import Dict, Optional, Generator, Any, List, Tuple
from dataclasses import dataclass
import time

import polars as pl
import pandas as pd

import sys as _sys

_sys.path.insert(0, str(Path(__file__).parent.parent))
from configs import ProjectConfig, load_config


# Configure module logger
logger = logging.getLogger(__name__)


@dataclass
class LoadResult:
    """Result container for CSV loading operations."""

    success: bool
    data: Optional[pl.DataFrame] = None
    rows_loaded: int = 0
    rows_skipped: int = 0
    errors: List[str] = None
    load_time_seconds: float = 0.0

    def __post_init__(self):
        if self.errors is None:
            self.errors = []


class CSVLoader:
    """
    Production-grade CSV loader with support for Polars and Pandas backends.

    Features:
    - Automatic encoding detection
    - Explicit dtype specification for memory optimization
    - Chunked reading for large files
    - Comprehensive error handling and logging

    Example:
        >>> loader = CSVLoader()
        >>> result = loader.load("data/raw/large_file.csv")
        >>> if result.success:
        >>>     print(f"Loaded {result.rows_loaded} rows")
    """

    # Common encodings to try (order matters - most common first)
    ENCODINGS = (
        "utf-8",
        "utf-8-sig",
        "gbk",
        "gb2312",
        "latin-1",
        "cp1252",
        "iso-8859-1",
    )

    # Polars dtype mapping
    POLARS_DTYPES = {
        "int8": pl.Int8,
        "int16": pl.Int16,
        "int32": pl.Int32,
        "int64": pl.Int64,
        "uint8": pl.UInt8,
        "uint16": pl.UInt16,
        "uint32": pl.UInt32,
        "uint64": pl.UInt64,
        "float32": pl.Float32,
        "float64": pl.Float64,
        "bool": pl.Boolean,
        "str": pl.Utf8,
        "string": pl.Utf8,
        "date": pl.Date,
        "datetime": pl.Datetime,
        "time": pl.Time,
        "binary": pl.Binary,
        "categorical": pl.Categorical,
    }

    def __init__(self, config: Optional[ProjectConfig] = None):
        """
        Initialize CSVLoader.

        Args:
            config: Project configuration. Uses default if None.
        """
        self.config = config or load_config()
        self._setup_logging()

    def _setup_logging(self):
        """Configure logging based on project config."""
        log_config = self.config.logging

        if log_config.file_output:
            log_dir = Path(log_config.log_dir)
            log_dir.mkdir(exist_ok=True)

            log_file = log_dir / "loader.log"
            file_handler = logging.FileHandler(log_file, encoding="utf-8")
            file_handler.setLevel(getattr(logging, log_config.log_level))
            file_handler.setFormatter(logging.Formatter(log_config.log_format))

            if not logger.handlers:
                logger.addHandler(file_handler)

        if log_config.console_output and not any(
            isinstance(h, logging.StreamHandler) for h in logger.handlers
        ):
            console_handler = logging.StreamHandler()
            console_handler.setLevel(getattr(logging, log_config.log_level))
            console_handler.setFormatter(logging.Formatter(log_config.log_format))
            logger.addHandler(console_handler)

        logger.setLevel(getattr(logging, log_config.log_level))

    def _detect_encoding(self, file_path: Path) -> str:
        """
        Detect file encoding by trying common encodings.

        Args:
            file_path: Path to the file

        Returns:
            Detected encoding string (Polars-compatible: utf8 instead of utf-8)
        """
        for encoding in self.ENCODINGS:
            try:
                with open(file_path, "r", encoding=encoding) as f:
                    f.read(1024 * 10)  # Read first 10KB
                logger.debug(f"Detected encoding: {encoding} for {file_path.name}")
                # Polars uses 'utf8' instead of 'utf-8'
                if encoding == "utf-8":
                    return "utf8"
                return encoding
            except (UnicodeDecodeError, UnicodeError):
                continue

        logger.warning(f"Could not detect encoding for {file_path.name}, using utf8")
        return "utf8"

    def _get_polars_dtypes(self, dtype_map: Dict[str, str]) -> Dict[str, pl.DataType]:
        """
        Convert string dtype map to Polars dtype objects.

        Args:
            dtype_map: Dictionary mapping column names to dtype strings

        Returns:
            Dictionary mapping column names to Polars DataType objects
        """
        polars_dtypes = {}
        for col, dtype_str in dtype_map.items():
            if dtype_str in self.POLARS_DTYPES:
                polars_dtypes[col] = self.POLARS_DTYPES[dtype_str]
            else:
                logger.warning(
                    f"Unknown dtype '{dtype_str}' for column '{col}', using default"
                )
        return polars_dtypes

    def load(
        self,
        file_path: str,
        columns: Optional[Dict[str, str]] = None,
        chunk_size: Optional[int] = None,
        backend: str = "polars",
    ) -> LoadResult:
        """
        Load a CSV file with error handling and optimization.

        Args:
            file_path: Path to the CSV file
            columns: Optional column name -> dtype mapping. Uses config if None.
            chunk_size: Rows per chunk for large files. Uses config if None.
            backend: "polars" or "pandas"

        Returns:
            LoadResult with loaded data or error information
        """
        start_time = time.time()
        result = LoadResult(success=False)

        path = Path(file_path)
        if not path.exists():
            result.errors.append(f"File not found: {file_path}")
            logger.error(f"File not found: {file_path}")
            return result

        # Use configured columns if not provided
        if columns is None:
            columns = self.config.data.columns

        # Use configured chunk_size if not provided
        if chunk_size is None:
            chunk_size = self.config.loader.chunk_size

        file_size_mb = path.stat().st_size / (1024 * 1024)
        logger.info(
            f"Loading {path.name} ({file_size_mb:.1f} MB) with {backend} backend"
        )

        try:
            if backend.lower() == "polars":
                result = self._load_polars(path, columns, chunk_size)
            elif backend.lower() == "pandas":
                result = self._load_pandas(path, columns, chunk_size)
            else:
                result.errors.append(f"Unknown backend: {backend}")
                logger.error(f"Unknown backend: {backend}")
                return result

            result.load_time_seconds = time.time() - start_time
            logger.info(
                f"Loaded {result.rows_loaded} rows in {result.load_time_seconds:.2f}s "
                f"({result.rows_skipped} rows skipped)"
            )

        except Exception as e:
            result.errors.append(f"Unexpected error: {str(e)}")
            logger.error(f"Error loading {path.name}: {str(e)}", exc_info=True)

        return result

    def _load_polars(
        self, file_path: Path, columns: Dict[str, str], chunk_size: int
    ) -> LoadResult:
        """
        Load CSV using Polars backend.

        Args:
            file_path: Path to CSV file
            columns: Column dtype mapping
            chunk_size: Rows per chunk

        Returns:
            LoadResult
        """
        result = LoadResult(success=False)
        encoding = self._detect_encoding(file_path)
        polars_dtypes = self._get_polars_dtypes(columns)

        # Select only dtypes we know how to handle
        schema_overrides = {
            col: dtype
            for col, dtype in polars_dtypes.items()
            if col != "date"  # Handle date separately
        }

        try:
            # Try scan_csv first for memory efficiency (lazy evaluation)
            logger.info(f"Scanning CSV with Polars (lazy mode)...")

            df = pl.scan_csv(
                file_path,
                encoding=encoding,
                schema_overrides=schema_overrides if schema_overrides else None,
                truncate_ragged_lines=True,
            )

            # Collect with error handling
            df = df.collect()

            # Handle date columns
            date_cols = [col for col, dtype in columns.items() if dtype == "date"]
            for col in date_cols:
                if col in df.columns:
                    try:
                        df = df.with_columns(
                            pl.col(col).str.strptime(pl.Date, "%Y-%m-%d", strict=False)
                        )
                        logger.debug(f"Converted {col} to Date type")
                    except Exception as e:
                        logger.warning(f"Could not convert {col} to Date: {e}")

            result.data = df
            result.rows_loaded = len(df)
            result.success = True

        except Exception as e:
            logger.warning(f"Lazy scan failed, trying eager read: {e}")
            result = self._load_polars_eager(file_path, polars_dtypes, encoding, result)

        return result

    def _load_polars_eager(
        self,
        file_path: Path,
        polars_dtypes: Dict[str, pl.DataType],
        encoding: str,
        result: LoadResult,
    ) -> LoadResult:
        """
        Fallback eager loading with Polars.

        Args:
            file_path: Path to CSV file
            polars_dtypes: Polars dtype mapping
            encoding: File encoding
            result: LoadResult to populate

        Returns:
            LoadResult
        """
        try:
            df = pl.read_csv(
                file_path,
                encoding=encoding,
                schema_overrides=polars_dtypes,
                truncate_ragged_lines=True,
            )

            result.data = df
            result.rows_loaded = len(df)
            result.success = True

        except Exception as e:
            result.errors.append(f"Polars eager read failed: {str(e)}")
            logger.error(f"Polars eager read failed: {str(e)}")

        return result

    def _load_pandas(
        self, file_path: Path, columns: Dict[str, str], chunk_size: int
    ) -> LoadResult:
        """
        Load CSV using Pandas backend with chunking for large files.

        Args:
            file_path: Path to CSV file
            columns: Column dtype mapping
            chunk_size: Rows per chunk

        Returns:
            LoadResult
        """
        result = LoadResult(success=False)
        encoding = self._detect_encoding(file_path)

        # Convert to pandas dtypes
        pandas_dtypes = {}
        for col, dtype in columns.items():
            if dtype in ("int8", "int16", "int32", "int64"):
                pandas_dtypes[col] = dtype
            elif dtype in ("float32", "float64"):
                pandas_dtypes[col] = dtype
            elif dtype in ("str", "string"):
                pandas_dtypes[col] = "str"
            elif dtype == "date":
                pandas_dtypes[col] = "str"  # Will convert later
            elif dtype == "bool":
                pandas_dtypes[col] = "bool"

        file_size_mb = file_path.stat().st_size / (1024 * 1024)

        try:
            if file_size_mb > 1000:  # > 1GB, use chunking
                logger.info(
                    f"Large file detected ({file_size_mb:.0f}MB), using chunked reading"
                )
                result = self._load_pandas_chunked(
                    file_path, pandas_dtypes, encoding, chunk_size, result
                )
            else:
                # Load entire file
                df = pd.read_csv(
                    file_path,
                    dtype=pandas_dtypes,
                    encoding=encoding,
                    on_bad_lines="warn",
                    engine="python",
                )

                # Convert date columns
                date_cols = [col for col, dtype in columns.items() if dtype == "date"]
                for col in date_cols:
                    if col in df.columns:
                        df[col] = pd.to_datetime(df[col], errors="coerce")

                result.data = pl.from_pandas(df)
                result.rows_loaded = len(df)
                result.success = True

        except Exception as e:
            result.errors.append(f"Pandas read failed: {str(e)}")
            logger.error(f"Pandas read failed: {str(e)}")

        return result

    def _load_pandas_chunked(
        self,
        file_path: Path,
        pandas_dtypes: Dict[str, str],
        encoding: str,
        chunk_size: int,
        result: LoadResult,
    ) -> LoadResult:
        """
        Load large CSV in chunks using Pandas.

        Args:
            file_path: Path to CSV file
            pandas_dtypes: Pandas dtype mapping
            encoding: File encoding
            chunk_size: Rows per chunk
            result: LoadResult to populate

        Returns:
            LoadResult
        """
        chunks = []
        total_rows = 0
        skipped_rows = 0

        try:
            reader = pd.read_csv(
                file_path,
                dtype=pandas_dtypes,
                encoding=encoding,
                chunksize=chunk_size,
                on_bad_lines="warn",
                engine="python",
            )

            for i, chunk in enumerate(reader):
                chunk_rows = len(chunk)
                total_rows += chunk_rows
                chunks.append(chunk)

                if (i + 1) % 10 == 0:
                    logger.info(f"Processed {i + 1} chunks ({total_rows:,} rows)")

            if chunks:
                df = pd.concat(chunks, ignore_index=True)
                result.data = pl.from_pandas(df)
                result.rows_loaded = len(df)
                result.success = True
            else:
                result.errors.append("No data chunks were loaded")

        except Exception as e:
            result.errors.append(f"Chunked read failed at row {total_rows}: {str(e)}")
            logger.error(f"Chunked read failed: {str(e)}")

        return result

    def load_directory(
        self, dir_path: str, pattern: str = "*.csv", **kwargs
    ) -> Dict[str, LoadResult]:
        """
        Load all CSV files in a directory.

        Args:
            dir_path: Path to directory
            pattern: Glob pattern for files
            **kwargs: Additional arguments passed to load()

        Returns:
            Dictionary mapping filenames to LoadResults
        """
        path = Path(dir_path)
        if not path.exists():
            logger.error(f"Directory not found: {dir_path}")
            return {}

        csv_files = list(path.glob(pattern))
        if not csv_files:
            logger.warning(f"No CSV files found in {dir_path}")
            return {}

        logger.info(f"Found {len(csv_files)} CSV files in {dir_path}")
        results = {}

        for csv_file in csv_files:
            result = self.load(str(csv_file), **kwargs)
            results[csv_file.name] = result

        # Summary
        successful = sum(1 for r in results.values() if r.success)
        logger.info(f"Loaded {successful}/{len(results)} files successfully")

        return results

    def load_chunked(
        self,
        file_path: str,
        chunk_size: Optional[int] = None,
        columns: Optional[Dict[str, str]] = None,
    ) -> Generator[Tuple[pl.DataFrame, int], None, None]:
        """
        Generator that yields chunks of data for memory-efficient processing.

        Args:
            file_path: Path to CSV file
            chunk_size: Rows per chunk. Uses config if None.
            columns: Column dtype mapping. Uses config if None.

        Yields:
            Tuple of (DataFrame chunk, chunk index)
        """
        path = Path(file_path)
        if not path.exists():
            logger.error(f"File not found: {file_path}")
            return

        if columns is None:
            columns = self.config.data.columns
        if chunk_size is None:
            chunk_size = self.config.loader.chunk_size

        encoding = self._detect_encoding(path)
        polars_dtypes = self._get_polars_dtypes(columns)

        logger.info(f"Starting chunked streaming of {path.name}")

        try:
            # Use Polars streaming for memory efficiency
            df = pl.scan_csv(
                path,
                encoding=encoding,
                schema_overrides=polars_dtypes,
                truncate_ragged_lines=True,
            )

            # Collect in batches
            total_rows = 0
            chunk_idx = 0

            # Process in partitions
            for batch in df.collect().iter_slices(chunk_size):
                total_rows += len(batch)
                chunk_idx += 1
                logger.debug(f"Yielding chunk {chunk_idx} ({len(batch)} rows)")
                yield batch, chunk_idx

            logger.info(
                f"Finished streaming {path.name}: {total_rows:,} total rows in {chunk_idx} chunks"
            )

        except Exception as e:
            logger.error(f"Chunked streaming failed: {str(e)}")
            raise


# Convenience functions for quick usage


def load_csv_polars(
    file_path: str,
    columns: Optional[Dict[str, str]] = None,
) -> pl.DataFrame:
    """
    Quick load CSV using Polars.

    Args:
        file_path: Path to CSV file
        columns: Optional column dtype mapping

    Returns:
        Polars DataFrame
    """
    loader = CSVLoader()
    result = loader.load(file_path, columns=columns, backend="polars")

    if not result.success:
        raise RuntimeError(f"Failed to load CSV: {result.errors}")

    return result.data


def load_csv_pandas(
    file_path: str,
    columns: Optional[Dict[str, str]] = None,
) -> pl.DataFrame:
    """
    Quick load CSV using Pandas.

    Args:
        file_path: Path to CSV file
        columns: Optional column dtype mapping

    Returns:
        Polars DataFrame (converted from Pandas)
    """
    loader = CSVLoader()
    result = loader.load(file_path, columns=columns, backend="pandas")

    if not result.success:
        raise RuntimeError(f"Failed to load CSV: {result.errors}")

    return result.data


def load_csv_chunked(
    file_path: str,
    chunk_size: int = 100_000,
    columns: Optional[Dict[str, str]] = None,
) -> Generator[pl.DataFrame, None, None]:
    """
    Generator for chunked CSV loading.

    Args:
        file_path: Path to CSV file
        chunk_size: Rows per chunk
        columns: Optional column dtype mapping

    Yields:
        DataFrame chunks
    """
    loader = CSVLoader()
    for chunk, _ in loader.load_chunked(file_path, chunk_size, columns):
        yield chunk


# Example usage
if __name__ == "__main__":
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Example 1: Simple load
    print("\n=== Example 1: Simple Load ===")
    loader = CSVLoader()

    # Example 2: Load with custom columns
    print("\n=== Example 2: Load with Custom Columns ===")
    custom_columns = {
        "id": "int64",
        "name": "str",
        "category": "categorical",
        "value": "float64",
        "date": "date",
        "score": "float64",
    }

    # Example 3: Chunked loading
    print("\n=== Example 3: Chunked Loading ===")
    # for chunk in load_csv_chunked("data/raw/large_file.csv", chunk_size=50000):
    #     print(f"Processing chunk with {len(chunk)} rows")
    #     # Process each chunk...

    print("\nModule loaded successfully. Use CSVLoader class for production usage.")
