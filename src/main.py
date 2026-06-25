"""
Main Data Processing Pipeline

This script demonstrates the complete data processing workflow using the CSVLoader module.
"""

import logging
from pathlib import Path
from typing import Dict, Any
import sys

import polars as pl

# Add project root and src to path for imports
_project_root = str(Path(__file__).parent.parent)
sys.path.insert(0, _project_root)
sys.path.insert(0, str(Path(__file__).parent))

from loader import CSVLoader, LoadResult
from configs import load_config
from parallel_processor import ParallelCSVProcessor


def setup_logging():
    """Configure logging for the pipeline."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler("logs/pipeline.log", encoding="utf-8"),
        ],
    )
    return logging.getLogger(__name__)


def process_data(df, logger):
    """
    Process the loaded data (cleaning, transformation, etc.).

    Args:
        df: Polars DataFrame
        logger: Logger instance

    Returns:
        Processed DataFrame
    """
    import polars as pl

    logger.info("Starting data processing...")
    original_rows = len(df)

    # Log missing values
    null_counts = {col: df[col].null_count() for col in df.columns}
    logger.info(f"Missing values per column: {null_counts}")

    # Drop rows with all null values
    df = df.drop_nulls()

    # Fill numeric nulls with median
    numeric_cols = [
        col
        for col in df.columns
        if df[col].dtype
        in (pl.Float32, pl.Float64, pl.Int32, pl.Int64, pl.UInt32, pl.UInt64)
    ]
    for col in numeric_cols:
        if df[col].null_count() > 0:
            median_val = df[col].median()
            df = df.with_columns(pl.col(col).fill_null(median_val))
            logger.info(f"Filled {col} nulls with median: {median_val}")

    # Fill string nulls with "Unknown"
    string_cols = [col for col in df.columns if df[col].dtype == pl.Utf8]
    for col in string_cols:
        if df[col].null_count() > 0:
            df = df.with_columns(pl.col(col).fill_null("Unknown"))
            logger.info(f"Filled {col} nulls with 'Unknown'")

    processed_rows = len(df)
    logger.info(f"Data processing complete: {original_rows} -> {processed_rows} rows")

    return df


def analyze_data(df, logger):
    """
    Perform basic data analysis.

    Args:
        df: Polars DataFrame
        logger: Logger instance

    Returns:
        Dictionary with analysis results
    """
    import polars as pl

    logger.info("Starting data analysis...")
    results = {}

    # Basic statistics
    results["summary"] = df.describe()
    logger.info("Generated summary statistics")

    # Group by category (if exists)
    if "category" in df.columns:
        grouped = df.group_by("category").agg(
            [
                pl.col("value").mean().alias("avg_value"),
                pl.col("score").mean().alias("avg_score"),
                pl.col("id").count().alias("count"),
            ]
        )
        results["by_category"] = grouped
        logger.info("Generated category aggregations")

    return results


def save_results(df, output_path, logger):
    """
    Save processed data to file.

    Args:
        df: Polars DataFrame
        output_path: Output file path
        logger: Logger instance
    """
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    df.write_csv(output_path)
    logger.info(f"Saved results to {output_path}")


def main():
    """Main execution function."""
    logger = setup_logging()

    logger.info("=" * 60)
    logger.info("Starting CSV Data Processing Pipeline")
    logger.info("=" * 60)

    # Load configuration
    config = load_config()

    # Initialize loader
    loader = CSVLoader(config)

    # Example 1: Load a single file
    logger.info("\n--- Example 1: Load Single File ---")
    result = loader.load("data/raw/sample_data.csv")

    if not result.success:
        logger.error(f"Failed to load data: {result.errors}")
        return

    df = result.data
    logger.info(f"Loaded {result.rows_loaded} rows in {result.load_time_seconds:.2f}s")

    # Process data
    logger.info("\n--- Processing Data ---")
    processed_df = process_data(df, logger)

    # Analyze data
    logger.info("\n--- Analyzing Data ---")
    analysis = analyze_data(processed_df, logger)

    # Print and save analysis results
    logger.info("\n--- Saving Analysis Results ---")

    for key, value in analysis.items():
        logger.info(f"\n{key}:")
        logger.info(value)

        # Save each analysis result to separate file
        output_file = f"data/processed/analysis_{key}.csv"
        if isinstance(value, pl.DataFrame):
            save_results(value, output_file, logger)

    # Save cleaned data
    logger.info("\n--- Saving Cleaned Data ---")
    save_results(processed_df, "data/processed/cleaned_data.csv", logger)

    # Additional: Save high-value products (value > 200)
    high_value = processed_df.filter(pl.col("value") > 200)
    if len(high_value) > 0:
        save_results(high_value, "data/processed/high_value_products.csv", logger)
        logger.info(f"Saved {len(high_value)} high-value products")

    # Additional: Save products by score (top 5)
    top_scored = processed_df.sort("score", descending=True).head(5)
    save_results(top_scored, "data/processed/top5_by_score.csv", logger)
    logger.info("Saved top 5 products by score")

    # Example 2: Load all files in directory
    logger.info("\n--- Example 2: Load Directory ---")
    results = loader.load_directory("data/raw/", pattern="*.csv")

    for filename, load_result in results.items():
        if load_result.success:
            logger.info(f"✓ {filename}: {load_result.rows_loaded} rows")
        else:
            logger.error(f"✗ {filename}: {load_result.errors}")

    # Example 3: Chunked loading (for very large files)
    logger.info("\n--- Example 3: Chunked Loading ---")
    logger.info("Use loader.load_chunked() for files larger than available RAM:")
    logger.info(
        "  for chunk in loader.load_chunked('large_file.csv', chunk_size=50000):"
    )
    logger.info("      process(chunk)")

    # Example 4: Parallel processing (for 10GB+ files)
    logger.info("\n--- Example 4: Parallel Processing (10GB+ files) ---")

    # Method A: Polars native parallelism (recommended, simple)
    logger.info("\n[4A] Polars Native Parallelism:")
    processor = ParallelCSVProcessor()
    parallel_result = processor.process_with_polars_native(
        file_path="data/raw/sample_data.csv",
        output_path="data/processed/parallel_polars_result.csv",
        filter_expr=pl.col("value") > 80,
        group_by_cols=["category"],
        agg_exprs=[
            pl.col("value").mean().alias("avg_value"),
            pl.col("score").mean().alias("avg_score"),
            pl.len().alias("count"),
        ],
    )
    logger.info(f"Polars native result:\n{parallel_result}")

    # Method B: Manual multiprocessing (for custom logic)
    logger.info("\n[4B] Manual Multiprocessing:")
    mp_processor = ParallelCSVProcessor(n_workers=2)
    mp_result = mp_processor.process_file(
        file_path="data/raw/sample_data.csv",
        output_path="data/processed/parallel_mp_result.csv",
    )
    logger.info(f"Multiprocessing result: {len(mp_result)} rows")

    logger.info("\n" + "=" * 60)
    logger.info("Pipeline completed successfully!")
    logger.info("=" * 60)


if __name__ == "__main__":
    # Create logs directory if it doesn't exist
    Path("logs").mkdir(exist_ok=True)

    main()
