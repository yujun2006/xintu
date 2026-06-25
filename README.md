# Python CSV Data Processing Project

Production-grade project structure for parsing and cleaning CSV data at scale (1-5GB).

## Tech Stack Recommendation

Based on your requirements (1-5GB files, single machine):

| Library | Use Case | Performance | Memory |
|---------|----------|-------------|--------|
| **Polars** | Primary (recommended) | ⚡ Very Fast (Rust-based) | Low |
| Pandas | Fallback/compatibility | Moderate | High |
| Dask | Distributed (>5GB) | Parallel | Low |

**Selected: Polars** - Best for 1-5GB files with low memory footprint.

## Project Structure

```
.
├── configs/                    # Configuration files
│   ├── __init__.py
│   └── default_config.yaml
├── data/
│   ├── raw/                    # Place your raw CSV files here
│   ├── processed/              # Processed data will be saved here
│   ├── interim/                # Intermediate processing results
│   └── external/               # External reference data
├── docs/                       # Documentation
├── logs/                       # Log files will be generated here
├── notebooks/                  # Jupyter notebooks for exploration
├── src/
│   ├── __init__.py
│   ├── loader.py               # CSV loading module (main component)
│   ├── main.py                 # Main data processing script
│   ├── models/                 # Data models
│   │   └── __init__.py
│   └── utils/                  # Utility functions
│       └── __init__.py
├── tests/                      # Test files
├── requirements.txt            # Python dependencies
└── README.md                   # This file
```

## Setup Instructions

### 1. Create Virtual Environment (Recommended)

**Windows (PowerShell):**
```powershell
python -m venv venv
.\venv\Scripts\activate
```

**Windows (CMD):**
```cmd
python -m venv venv
venv\Scripts\activate.bat
```

**Linux/macOS/Git Bash:**
```bash
python3 -m venv venv
source venv/bin/activate
```

### 2. Install Dependencies

```bash
python -m pip install -r requirements.txt
```

### 3. Prepare Data

Place your CSV files in the `data/raw/` directory.

### 4. Run the Script

```bash
python src/main.py
```

## Features

### CSV Loader (`src/loader.py`)

**Core Capabilities:**
- **Multi-backend support**: Polars (recommended) and Pandas
- **Automatic encoding detection**: Tries UTF-8, GBK, Latin-1, etc.
- **Explicit dtype specification**: Optimize memory usage
- **Chunked reading**: Handle files larger than available RAM
- **Comprehensive error handling**: Skip/log bad rows instead of crashing

**Usage Examples:**

```python
from src.loader import CSVLoader, load_csv_polars

# Example 1: Simple load
loader = CSVLoader()
result = loader.load("data/raw/my_file.csv")

if result.success:
    df = result.data  # Polars DataFrame
    print(f"Loaded {result.rows_loaded} rows in {result.load_time_seconds:.2f}s")

# Example 2: Quick load with custom columns
custom_columns = {
    "id": "int64",
    "name": "str",
    "category": "str",
    "value": "float64",
    "date": "date",
    "score": "float64"
}
df = load_csv_polars("data/raw/my_file.csv", columns=custom_columns)

# Example 3: Chunked loading for memory efficiency
for chunk in loader.load_chunked("data/raw/large_file.csv", chunk_size=50000):
    # Process each chunk
    process(chunk)

# Example 4: Load all CSVs in a directory
results = loader.load_directory("data/raw/", pattern="*.csv")
```

### Data Cleaning (`src/main.py`)

- Removes rows with all NaN values
- Fills missing numeric values with median
- Fills missing categorical values with mode
- Auto-detects and converts datetime columns

### Logging

- Comprehensive logging to both file and console
- Log files stored in `logs/` directory
- Configurable log levels via `configs/default_config.yaml`

## Configuration

Edit `configs/default_config.yaml` to customize:

```yaml
data:
  columns:
    id: "int64"
    name: "str"
    category: "str"
    value: "float64"
    date: "date"
    score: "float64"

loader:
  chunk_size: 100000
  encodings:
    - "utf-8"
    - "gbk"
    - "latin-1"
  on_bad_lines: "warn"
```

## Performance Tips

1. **Use Polars over Pandas** for files > 1GB (2-5x faster)
2. **Enable chunked reading** for files > available RAM
3. **Specify dtypes explicitly** to reduce memory usage by 30-70%
4. **Use categorical dtypes** for columns with repeated string values
5. **Process in parallel** with Polars' built-in multi-threading

## Dependencies

- **polars**: Fast DataFrame library (Rust-based)
- **pandas**: Data manipulation (fallback)
- **numpy**: Numerical computing
- **pyarrow**: Arrow format support
- **pyyaml**: Configuration files
- **loguru**: Advanced logging (optional)

## Development

### Code Quality

```bash
# Format code
black src/ tests/

# Lint
ruff check src/ tests/

# Run tests
pytest tests/ -v
```

## Customization

Edit `src/loader.py` to customize:
- Encoding detection logic
- Error handling behavior
- Dtype mappings
- Chunk processing strategies

Edit `src/main.py` to customize:
- Data cleaning logic
- Analysis methods
- Output formats
