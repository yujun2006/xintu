"""
High-Performance Parallel CSV Processor

Designed for files 10GB+ with:
- Multiprocessing parallel chunk processing
- Polars lazy evaluation & memory mapping
- Efficient result merging (Reduce)
"""

import os
import logging
from pathlib import Path
from typing import Dict, Optional, List, Callable, Any
from dataclasses import dataclass
from multiprocessing import Pool, cpu_count
from concurrent.futures import ProcessPoolExecutor, as_completed
import time

import polars as pl

logger = logging.getLogger(__name__)


@dataclass
class ChunkResult:
    """Result from processing a single chunk."""

    chunk_id: int
    data: Optional[pl.DataFrame] = None
    row_count: int = 0
    error: Optional[str] = None
    processing_time: float = 0.0


class ParallelCSVProcessor:
    """
    High-performance CSV processor for large files (10GB+).

    Architecture:
    ┌─────────────────────────────────────────────────────────────┐
    │                    Large CSV File (10GB+)                   │
    └─────────────────────────┬───────────────────────────────────┘
                              │
                              ▼
    ┌─────────────────────────────────────────────────────────────┐
    │              File Splitter (by row count)                   │
    │         Split into N chunks based on CPU cores             │
    └─────────────────────────┬───────────────────────────────────┘
                              │
            ┌─────────────────┼─────────────────┐
            ▼                 ▼                 ▼
    ┌───────────────┐ ┌───────────────┐ ┌───────────────┐
    │  Worker CPU 1 │ │  Worker CPU 2 │ │  Worker CPU N │
    │  (Process)    │ │  (Process)    │ │  (Process)    │
    │  ┌─────────┐  │ │  ┌─────────┐  │ │  ┌─────────┐  │
    │  │ Polars  │  │ │  │ Polars  │  │ │  │ Polars  │  │
    │  │  Lazy   │  │ │  │  Lazy   │  │ │  │  Lazy   │  │
    │  │ Eval    │  │ │  │ Eval    │  │ │  │ Eval    │  │
    │  └─────────┘  │ │  └─────────┘  │ │  └─────────┘  │
    └───────────────┘ └───────────────┘ └───────────────┘
            │                 │                 │
            └─────────────────┼─────────────────┘
                              │
                              ▼
    ┌─────────────────────────────────────────────────────────────┐
    │              Reduce: Merge Results                          │
    │         pl.concat() + Final Aggregation                    │
    └─────────────────────────┬───────────────────────────────────┘
                              │
                              ▼
    ┌─────────────────────────────────────────────────────────────┐
    │                   Final Result DataFrame                   │
    └─────────────────────────────────────────────────────────────┘
    """

    def __init__(self, n_workers: Optional[int] = None):
        """
        Initialize parallel processor.

        Args:
            n_workers: Number of worker processes. Defaults to CPU count.
        """
        self.n_workers = n_workers or cpu_count()
        logger.info(f"Initialized ParallelCSVProcessor with {self.n_workers} workers")

    def _split_file_by_rows(
        self, file_path: Path, n_chunks: int
    ) -> List[Dict[str, Any]]:
        """
        Split CSV file into chunks by row count.

        Uses Polars to quickly count total rows, then calculate split points.

        Args:
            file_path: Path to CSV file
            n_chunks: Number of chunks to create

        Returns:
            List of chunk info dicts with start_row and row_count
        """
        logger.info(f"Counting rows in {file_path.name}...")

        # Quick row count using Polars scan (memory efficient)
        # Polars scan_csv 使用 Arrow 内存格式，惰性求值避免全量加载
        total_rows = pl.scan_csv(file_path).select(pl.len()).collect().item()

        rows_per_chunk = total_rows // n_chunks
        remainder = total_rows % n_chunks

        chunks = []
        current_start = 0

        for i in range(n_chunks):
            # Distribute remainder rows to first chunks
            chunk_size = rows_per_chunk + (1 if i < remainder else 0)

            chunks.append(
                {
                    "chunk_id": i,
                    "file_path": str(file_path),
                    "start_row": current_start,
                    "row_count": chunk_size,
                }
            )

            current_start += chunk_size

        logger.info(
            f"Split {total_rows:,} rows into {n_chunks} chunks (~{rows_per_chunk:,} rows each)"
        )
        return chunks

    @staticmethod
    def _process_chunk(args: Dict[str, Any]) -> ChunkResult:
        """
        Process a single chunk (runs in separate process).

        This function must be static for pickling in multiprocessing.

        Args:
            args: Dictionary with chunk info

        Returns:
            ChunkResult with processed data
        """
        chunk_id = args["chunk_id"]
        file_path = args["file_path"]
        start_row = args["start_row"]
        row_count = args["row_count"]

        start_time = time.time()

        try:
            # Use Polars lazy evaluation for memory efficiency
            # scan_csv -> lazy evaluation, only loads what's needed
            # Polars 内部使用 Arrow 列式存储，自动优化内存：
            #   - 谓词下推：只读取满足条件的行
            #   - 投影下推：只读取需要的列
            #   - 多线程并行：自动利用多核 CPU
            df = (
                pl.scan_csv(file_path)
                .slice(start_row, row_count)  # Select chunk range
                .collect()  # Execute and load into memory
            )

            # ============================================================
            # ADD YOUR CUSTOM PROCESSING HERE
            # Example transformations:
            # ============================================================

            # 1. Filter invalid rows
            df = df.drop_nulls()

            # 2. Type conversions
            if "value" in df.columns:
                df = df.with_columns(pl.col("value").cast(pl.Float64))

            # 3. Add computed columns
            if "value" in df.columns and "quantity" in df.columns:
                df = df.with_columns(
                    (pl.col("value") * pl.col("quantity")).alias("total_value")
                )

            # 4. Filter conditions
            if "value" in df.columns:
                df = df.filter(pl.col("value") > 0)

            processing_time = time.time() - start_time

            logger.debug(
                f"Chunk {chunk_id}: processed {len(df)} rows in {processing_time:.2f}s"
            )

            return ChunkResult(
                chunk_id=chunk_id,
                data=df,
                row_count=len(df),
                processing_time=processing_time,
            )

        except Exception as e:
            processing_time = time.time() - start_time
            error_msg = f"Chunk {chunk_id} failed: {str(e)}"
            logger.error(error_msg)

            return ChunkResult(
                chunk_id=chunk_id, error=error_msg, processing_time=processing_time
            )

    def _reduce_results(self, results: List[ChunkResult]) -> pl.DataFrame:
        """
        Merge all chunk results into final DataFrame (Reduce phase).

        Args:
            results: List of ChunkResult objects

        Returns:
            Merged Polars DataFrame
        """
        # Filter successful results
        successful = [r.data for r in results if r.data is not None and r.error is None]
        failed = [r for r in results if r.error is not None]

        if failed:
            logger.warning(f"{len(failed)} chunks failed:")
            for f in failed:
                logger.warning(f"  - {f.error}")

        if not successful:
            raise RuntimeError("All chunks failed processing")

        logger.info(f"Merging {len(successful)} successful chunks...")

        # Use pl.concat for efficient merging
        # Polars uses Arrow memory format - no data copying needed!
        combined = pl.concat(successful, how="vertical")

        # Optional: Sort by a key column
        if "id" in combined.columns:
            combined = combined.sort("id")

        logger.info(f"Merged result: {len(combined):,} rows")
        return combined

    def process_file(
        self,
        file_path: str,
        output_path: Optional[str] = None,
        custom_transform: Optional[Callable[[pl.DataFrame], pl.DataFrame]] = None,
    ) -> pl.DataFrame:
        """
        Main entry point: Process large CSV file in parallel.

        Args:
            file_path: Path to input CSV file
            output_path: Optional path to save result
            custom_transform: Optional custom transformation function

        Returns:
            Processed Polars DataFrame
        """
        path = Path(file_path)
        if not path.exists():
            raise FileNotFoundError(f"File not found: {file_path}")

        file_size_gb = path.stat().st_size / (1024**3)
        logger.info(
            f"Processing {path.name} ({file_size_gb:.2f} GB) with {self.n_workers} workers"
        )

        start_time = time.time()

        # Phase 1: Split file into chunks
        chunks = self._split_file_by_rows(path, self.n_workers)

        # Phase 2: Parallel processing
        logger.info("Starting parallel processing...")

        with ProcessPoolExecutor(max_workers=self.n_workers) as executor:
            # Submit all chunks
            futures = {
                executor.submit(self._process_chunk, chunk): chunk["chunk_id"]
                for chunk in chunks
            }

            # Collect results as they complete
            results = []
            for future in as_completed(futures):
                chunk_id = futures[future]
                try:
                    result = future.result(timeout=300)  # 5 min timeout per chunk
                    results.append(result)
                    logger.info(f"Chunk {chunk_id} completed: {result.row_count} rows")
                except Exception as e:
                    results.append(
                        ChunkResult(
                            chunk_id=chunk_id, error=f"Execution failed: {str(e)}"
                        )
                    )

        # Phase 3: Reduce (merge results)
        final_df = self._reduce_results(results)

        # Apply custom transform if provided
        if custom_transform:
            logger.info("Applying custom transformation...")
            final_df = custom_transform(final_df)

        # Phase 4: Save result
        if output_path:
            output = Path(output_path)
            output.parent.mkdir(parents=True, exist_ok=True)
            final_df.write_csv(output)
            logger.info(f"Saved result to {output}")

        total_time = time.time() - start_time
        total_rows = sum(r.row_count for r in results if r.error is None)

        logger.info(
            f"Processing complete: {total_rows:,} rows in {total_time:.2f}s "
            f"({total_rows / total_time:,.0f} rows/sec)"
        )

        return final_df

    def process_with_polars_native(
        self,
        file_path: str,
        output_path: Optional[str] = None,
        filter_expr: Optional[pl.Expr] = None,
        group_by_cols: Optional[List[str]] = None,
        agg_exprs: Optional[List[pl.Expr]] = None,
    ) -> pl.DataFrame:
        """
        Alternative: Use Polars' built-in parallelism (simpler approach).

        Polars automatically parallelizes operations across CPU cores.
        No need for manual multiprocessing code!

        Args:
            file_path: Path to CSV file
            output_path: Optional output path
            filter_expr: Optional filter expression (e.g., pl.col("value") > 100)
            group_by_cols: Optional columns to group by
            agg_exprs: Optional aggregation expressions

        Returns:
            Processed DataFrame
        """
        logger.info(f"Using Polars native parallelism for {file_path}")

        # Lazy evaluation - Polars optimizes and parallelizes automatically
        # Polars 使用 Arrow 内存格式，惰性求值实现零复制效果
        q = pl.scan_csv(file_path)

        # Apply filter
        if filter_expr is not None:
            q = q.filter(filter_expr)

        # Apply grouping and aggregation
        if group_by_cols and agg_exprs:
            q = q.group_by(group_by_cols).agg(agg_exprs)

        # Execute (collect) - Polars runs this in parallel automatically
        result = q.collect()

        if output_path:
            output = Path(output_path)
            output.parent.mkdir(parents=True, exist_ok=True)
            result.write_csv(output)
            logger.info(f"Saved result to {output}")

        return result


# =============================================================================
# USAGE EXAMPLES
# =============================================================================


def example_multiprocessing():
    """Example 1: Manual multiprocessing with chunk splitting."""
    print("\n" + "=" * 60)
    print("Example 1: Multiprocessing with Chunk Splitting")
    print("=" * 60)

    processor = ParallelCSVProcessor(n_workers=4)

    result = processor.process_file(
        file_path="data/raw/sample_data.csv",
        output_path="data/processed/parallel_result.csv",
    )

    print(f"Result: {len(result)} rows")
    print(result.head())


def example_polars_native():
    """Example 2: Polars native parallelism (recommended for most cases)."""
    print("\n" + "=" * 60)
    print("Example 2: Polars Native Parallelism (Simpler)")
    print("=" * 60)

    processor = ParallelCSVProcessor()

    # Filter + Aggregation in one shot
    result = processor.process_with_polars_native(
        file_path="data/raw/sample_data.csv",
        output_path="data/processed/polars_native_result.csv",
        filter_expr=pl.col("value") > 100,
        group_by_cols=["category"],
        agg_exprs=[
            pl.col("value").mean().alias("avg_value"),
            pl.col("score").mean().alias("avg_score"),
            pl.len().alias("count"),
        ],
    )

    print(f"Result:\n{result}")


def example_custom_transform():
    """Example 3: With custom transformation function."""
    print("\n" + "=" * 60)
    print("Example 3: Custom Transformation")
    print("=" * 60)

    def my_transform(df: pl.DataFrame) -> pl.DataFrame:
        """Custom business logic."""
        return df.with_columns(
            pl.col("value").rank(descending=True).alias("value_rank"),
            pl.when(pl.col("score") > 90)
            .then(pl.lit("Excellent"))
            .when(pl.col("score") > 80)
            .then(pl.lit("Good"))
            .otherwise(pl.lit("Average"))
            .alias("rating"),
        ).sort("value_rank")

    processor = ParallelCSVProcessor(n_workers=2)

    result = processor.process_file(
        file_path="data/raw/sample_data.csv",
        output_path="data/processed/custom_transform_result.csv",
        custom_transform=my_transform,
    )

    print(f"Result:\n{result}")


def benchmark_comparison():
    """Benchmark: Polars native vs Multiprocessing."""
    print("\n" + "=" * 60)
    print("Benchmark: Polars Native vs Multiprocessing")
    print("=" * 60)

    import time

    file_path = "data/raw/sample_data.csv"

    # Method 1: Polars native (lazy evaluation + Arrow memory)
    start = time.time()
    result1 = (
        pl.scan_csv(file_path)  # 惰性扫描，使用 Arrow 内存格式
        .filter(pl.col("value") > 50)
        .group_by("category")
        .agg(
            [
                pl.col("value").sum().alias("total_value"),
                pl.len().alias("count"),
            ]
        )
        .collect()  # 执行时才真正读取需要的数据
    )
    polars_time = time.time() - start
    print(f"Polars Native (lazy eval): {polars_time:.4f}s")

    # Method 2: Manual multiprocessing
    processor = ParallelCSVProcessor(n_workers=2)
    start = time.time()
    result2 = processor.process_with_polars_native(
        file_path=file_path,
        filter_expr=pl.col("value") > 50,
        group_by_cols=["category"],
        agg_exprs=[
            pl.col("value").sum().alias("total_value"),
            pl.len().alias("count"),
        ],
    )
    mp_time = time.time() - start
    print(f"Polars with API: {mp_time:.4f}s")

    print(f"\nBoth approaches use Polars' internal parallelism.")
    print(f"Manual multiprocessing only helps when you need custom per-chunk logic.")


def example_memory_mapping():
    """
    Example: Zero-copy processing with Polars lazy evaluation.

    场景：处理 100GB 文件，但只有 16GB 内存
    解决方案：惰性求值 + Arrow 列式存储

    Polars 的内存优化原理：
    1. scan_csv() 创建查询计划，不读取数据
    2. filter()/select() 添加操作到计划，仍不读取
    3. collect() 执行计划，只读取需要的数据
    4. Arrow 列式格式：内存紧凑，支持零复制
    """
    print("\n" + "=" * 60)
    print("Example: Zero-Copy Lazy Evaluation (100GB file, 16GB RAM)")
    print("=" * 60)

    file_path = "data/raw/sample_data.csv"

    print("\n1. Lazy Scan (不读取数据):")
    lazy_df = pl.scan_csv(file_path)
    print(f"   Type: {type(lazy_df)}")
    print(f"   Schema: {lazy_df.schema}")

    print("\n2. Add transformations (仍不读取):")
    query = (
        lazy_df.filter(pl.col("value") > 100)  # 只是记录过滤条件
        .select(["id", "name", "value"])  # 只是记录选择列
        .sort("value", descending=True)  # 只是记录排序
    )
    print(f"   Query plan created (not executed)")

    print("\n3. Collect (执行！智能读取):")
    result = query.collect()  # 这里才真正读取，只读需要的数据
    print(f"   Result: {len(result)} rows")
    print(result)

    print("\n4. Memory efficiency (Polars vs Pandas):")
    print("   Polars:")
    print("   - 惰性求值：只读取满足条件的行和需要的列")
    print("   - Arrow 列式存储：内存紧凑，比行式节省 30-70%")
    print("   - 多线程并行：自动利用多核 CPU")
    print("   - 谓词下推：过滤条件推到扫描层，减少 I/O")
    print("   Pandas:")
    print("   - 急切求值：read_csv() 立即加载整个文件到内存")
    print("   - 行式存储：内存占用较大")

    return result


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )

    # Run examples
    example_memory_mapping()  # 新增：内存映射示例
    example_polars_native()
    example_custom_transform()
    benchmark_comparison()
