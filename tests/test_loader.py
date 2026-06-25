"""
Tests for CSV Loader Module
"""

import pytest
import polars as pl
from pathlib import Path
import tempfile
import os

# Add src to path for imports
import sys

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from loader import CSVLoader, LoadResult, load_csv_polars


class TestCSVLoader:
    """Test cases for CSVLoader class."""

    @pytest.fixture
    def sample_csv(self, tmp_path):
        """Create a sample CSV file for testing."""
        csv_content = """id,name,category,value,date,score
1,Alice,electronics,100.5,2024-01-15,85.2
2,Bob,clothing,50.0,2024-01-16,92.1
3,Charlie,food,25.75,2024-01-17,78.5
4,Diana,electronics,200.0,2024-01-18,88.9
5,Eve,clothing,75.25,2024-01-19,95.0
"""
        csv_file = tmp_path / "test_data.csv"
        csv_file.write_text(csv_content, encoding="utf-8")
        return csv_file

    @pytest.fixture
    def bad_csv(self, tmp_path):
        """Create a CSV with bad rows for testing error handling."""
        csv_content = """id,name,category,value,date,score
1,Alice,electronics,100.5,2024-01-15,85.2
2,Bob,clothing,50.0,2024-01-16,92.1
bad_row,missing,columns
3,Charlie,food,25.75,2024-01-17,78.5
4,Diana,electronics,extra,columns,here,too
5,Eve,clothing,75.25,2024-01-19,95.0
"""
        csv_file = tmp_path / "bad_data.csv"
        csv_file.write_text(csv_content, encoding="utf-8")
        return csv_file

    def test_load_simple_csv(self, sample_csv):
        """Test loading a simple CSV file."""
        loader = CSVLoader()
        result = loader.load(str(sample_csv))

        assert result.success is True
        assert result.rows_loaded == 5
        assert result.data is not None
        assert isinstance(result.data, pl.DataFrame)

    def test_load_with_custom_dtypes(self, sample_csv):
        """Test loading with explicit dtype specification."""
        custom_columns = {
            "id": "int64",
            "name": "str",
            "category": "categorical",
            "value": "float64",
            "date": "date",
            "score": "float64",
        }

        loader = CSVLoader()
        result = loader.load(str(sample_csv), columns=custom_columns)

        assert result.success is True
        assert result.rows_loaded == 5

    def test_load_nonexistent_file(self):
        """Test loading a file that doesn't exist."""
        loader = CSVLoader()
        result = loader.load("nonexistent.csv")

        assert result.success is False
        assert len(result.errors) > 0

    def test_load_bad_csv(self, bad_csv):
        """Test error handling with bad rows."""
        loader = CSVLoader()
        result = loader.load(str(bad_csv))

        # Should still load valid rows
        assert result.success is True
        assert result.rows_loaded >= 3  # At least the valid rows

    def test_encoding_detection(self, tmp_path):
        """Test automatic encoding detection."""
        # Create a file with GBK encoding
        csv_content = "id,name\n1,测试\n2,数据"
        csv_file = tmp_path / "gbk_test.csv"
        csv_file.write_bytes(csv_content.encode("gbk"))

        loader = CSVLoader()
        result = loader.load(str(csv_file))

        # Should handle GBK encoding
        assert result.success is True

    def test_load_result_defaults(self):
        """Test LoadResult default values."""
        result = LoadResult(success=False)

        assert result.success is False
        assert result.data is None
        assert result.rows_loaded == 0
        assert result.rows_skipped == 0
        assert result.errors == []
        assert result.load_time_seconds == 0.0

    def test_polars_dtypes_mapping(self):
        """Test Polars dtype conversion."""
        loader = CSVLoader()

        dtypes = {
            "col1": "int64",
            "col2": "float64",
            "col3": "str",
            "col4": "date",
            "col5": "categorical",
        }

        polars_dtypes = loader._get_polars_dtypes(dtypes)

        assert polars_dtypes["col1"] == pl.Int64
        assert polars_dtypes["col2"] == pl.Float64
        assert polars_dtypes["col3"] == pl.Utf8
        assert polars_dtypes["col5"] == pl.Categorical


class TestConvenienceFunctions:
    """Test convenience functions."""

    @pytest.fixture
    def sample_csv(self, tmp_path):
        """Create a sample CSV file for testing."""
        csv_content = """id,name,value
1,Alice,100.5
2,Bob,50.0
3,Charlie,25.75
"""
        csv_file = tmp_path / "test_convenience.csv"
        csv_file.write_text(csv_content, encoding="utf-8")
        return csv_file

    def test_load_csv_polars(self, sample_csv):
        """Test load_csv_polars convenience function."""
        df = load_csv_polars(str(sample_csv))

        assert isinstance(df, pl.DataFrame)
        assert len(df) == 3


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
