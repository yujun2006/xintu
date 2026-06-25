# CSV 数据处理项目 - 运行文档

## 项目概述

本项目用于解析和清洗 CSV 数据，使用 Polars（Rust 编写）作为主要处理引擎，支持 1-5GB 规模的文件处理，并提供 10GB+ 超大文件的并行处理方案。

---

## 运行方式

### 1. 环境准备

```bash
cd C:\Users\qiu\workspace\xintu

# 激活虚拟环境
.\venv\Scripts\activate

# 安装依赖
pip install -r requirements.txt
```

### 2. 执行主程序

```bash
python src/main.py
```

### 3. 运行结果

程序执行后会输出：
- 控制台日志：实时显示处理进度
- 日志文件：`logs/pipeline.log`
- 处理后数据：`data/processed/` 目录下的多个 CSV 文件

---

## 输入文件说明

程序扫描 `data/raw/` 目录下的所有 CSV 文件：

### 文件 1: `sample_data.csv` (20 行)

**用途**: 主要测试数据，包含产品信息

| 列名 | 类型 | 说明 |
|------|------|------|
| id | int | 产品编号 |
| name | string | 产品名称 |
| category | string | 产品类别 |
| value | float | 产品价值 |
| date | date | 日期 |
| score | float | 评分 |

**数据示例**:
```
id,name,category,value,date,score
1,Product A,Electronics,150.5,2024-01-15,85
2,Product B,Clothing,89.99,2024-01-16,92
...
```

---

### 文件 2: `categories_detail.csv` (5 行)

**用途**: 产品类别详细信息

| 列名 | 类型 | 说明 |
|------|------|------|
| category_id | string | 类别 ID |
| category_name | string | 类别名称 |
| description | string | 类别描述 |
| department | string | 所属部门 |
| manager | string | 负责人 |
| budget | int | 预算 |

**数据示例**:
```
category_id,category_name,description,department,manager,budget
Electronics,Electronics,Electronic devices and accessories,Technology,Sarah Chen,500000
Clothing,Clothing,Apparel and fashion items,Fashion,Michael Lee,300000
...
```

---

### 文件 3: `sales_records.csv` (10 行)

**用途**: 销售记录

| 列名 | 类型 | 说明 |
|------|------|------|
| sale_id | string | 销售 ID |
| product_id | int | 产品 ID |
| sale_date | date | 销售日期 |
| quantity | int | 数量 |
| unit_price | float | 单价 |
| total_price | float | 总价 |
| customer_id | string | 客户 ID |
| region | string | 区域 |

**数据示例**:
```
sale_id,product_id,sale_date,quantity,unit_price,total_price,customer_id,region
S001,1,2024-02-01,5,150.5,752.5,C001,North
S002,2,2024-02-02,10,89.99,899.9,C002,South
...
```

---

### 文件 4: `suppliers.csv` (6 行)

**用途**: 供应商信息

| 列名 | 类型 | 说明 |
|------|------|------|
| supplier_id | string | 供应商 ID |
| supplier_name | string | 供应商名称 |
| location | string | 所在地 |
| contact_email | string | 联系邮箱 |
| rating | float | 评分 |
| product_category | string | 供应类别 |

**数据示例**:
```
supplier_id,supplier_name,location,contact_email,rating,product_category
SUP001,TechCorp Inc.,Shanghai,sales@techcorp.com,4.5,Electronics
SUP002,FashionWorld Co.,Beijing,contact@fashionworld.com,4.2,Clothing
...
```

---

## 处理流程

### Step 1: 数据加载
```
Loading sample_data.csv (0.0 MB) with polars backend
Scanning CSV with Polars (lazy mode)...
Loaded 20 rows in 0.01s
```

### Step 2: 数据清洗
```
Missing values per column: {'id': 0, 'name': 0, 'category': 0, 'value': 0, 'date': 0, 'score': 0}
Data processing complete: 20 -> 20 rows
```

**清洗操作**:
- 删除全空行
- 数值列：用中位数填充空值
- 字符串列：用 "Unknown" 填充空值

### Step 3: 数据分析
```
Generated summary statistics
Generated category aggregations
```

**分析内容**:
- 汇总统计（count, mean, std, min, max, quartiles）
- 按类别分组聚合（平均值、平均分、数量）

### Step 4: 并行处理（10GB+ 文件）
```
[4A] Polars Native Parallelism:
Using Polars native parallelism for data/raw/sample_data.csv
Saved result to data/processed/parallel_polars_result.csv

[4B] Manual Multiprocessing:
Processing sample_data.csv (0.00 GB) with 2 workers
Split 20 rows into 2 chunks (~10 rows each)
Starting parallel processing...
Chunk 0 completed: 10 rows
Chunk 1 completed: 10 rows
Merging 2 successful chunks...
Saved result to data/processed/parallel_mp_result.csv
```

**并行处理方案**:
- **Polars 原生**：惰性求值 + Arrow 列式存储，自动并行
- **手动多进程**：ProcessPoolExecutor 切块并行处理

### Step 5: 保存结果
```
Saved results to data/processed/cleaned_data.csv
Saved results to data/processed/analysis_summary.csv
Saved results to data/processed/analysis_by_category.csv
Saved results to data/processed/high_value_products.csv
Saved results to data/processed/top5_by_score.csv
```

---

## Polars 内存优化原理

本项目使用 Polars 的核心技术实现高效内存使用：

```
┌─────────────────────────────────────────────────────────────────┐
│  1. 惰性求值 (Lazy Evaluation)                                   │
│     - scan_csv() 创建查询计划，不读取数据                        │
│     - collect() 执行计划，只读取需要的数据                       │
├─────────────────────────────────────────────────────────────────┤
│  2. Arrow 列式存储 (Columnar Memory)                             │
│     - 内存紧凑，比行式 (Pandas) 节省 30-70%                      │
│     - 支持 SIMD 指令集，CPU 缓存友好                             │
├─────────────────────────────────────────────────────────────────┤
│  3. 查询优化 (Query Optimization)                                │
│     - 谓词下推: 过滤条件推到扫描层，减少 I/O                      │
│     - 投影下推: 只读需要的列                                     │
│     - 多线程并行: 自动利用多核 CPU                               │
└─────────────────────────────────────────────────────────────────┘
```

**代码示例**：
```python
# 惰性求值 - 不读数据，只建计划
lazy_df = pl.scan_csv("huge.csv")
query = lazy_df.filter(col > 100).select(["a", "b"])

# 执行 - 只读需要的数据
result = query.collect()  # 这里才真正读取
```

---

## 输出文件

### 主要输出文件

| 文件 | 说明 | 行数 |
|------|------|------|
| `cleaned_data.csv` | 清洗后的完整数据 | 20 |
| `analysis_summary.csv` | 汇总统计 | 9 |
| `analysis_by_category.csv` | 按类别聚合 | 4 |
| `high_value_products.csv` | 高价值产品 (value>200) | 4 |
| `top5_by_score.csv` | 评分 Top 5 | 5 |
| `parallel_polars_result.csv` | Polars 原生并行结果 | 3 |
| `parallel_mp_result.csv` | 手动多进程结果 | 20 |

### 分析结果摘要

#### 按类别统计

| 类别 | 平均价值 | 平均评分 | 数量 |
|------|----------|----------|------|
| Electronics | 221.91 | 90.75 | 8 |
| Clothing | 86.92 | 85.83 | 6 |
| Home | 85.16 | 78.33 | 3 |
| Food | 42.50 | 80.67 | 3 |

#### 高价值产品 (value > 200)

| id | name | category | value | score |
|----|------|----------|-------|-------|
| 3 | Product C | Electronics | 299.0 | 88 |
| 11 | Product K | Electronics | 250.0 | 91 |
| 17 | Product Q | Electronics | 220.0 | 90 |
| 20 | Product T | Electronics | 300.0 | 94 |

---

## 目录结构

```
xintu/
├── data/
│   ├── raw/                    # 输入：4 个 CSV 文件
│   │   ├── sample_data.csv         (20 行)
│   │   ├── categories_detail.csv   (5 行)
│   │   ├── sales_records.csv       (10 行)
│   │   └── suppliers.csv           (6 行)
│   └── processed/              # 输出：处理后数据
│       ├── cleaned_data.csv            (20 行)
│       ├── analysis_summary.csv        (9 行)
│       ├── analysis_by_category.csv    (4 行)
│       ├── high_value_products.csv     (4 行)
│       ├── top5_by_score.csv           (5 行)
│       ├── parallel_polars_result.csv  (3 行)
│       └── parallel_mp_result.csv      (20 行)
├── logs/
│   └── pipeline.log            # 运行日志
├── src/
│   ├── loader.py               # CSV 加载模块
│   ├── main.py                 # 主程序
│   └── parallel_processor.py   # 并行处理器 (10GB+)
├── configs/
│   └── default_config.yaml     # 配置文件
├── docs/
│   ├── RUNDocumentation.md     # 运行文档
│   └── ARCHITECTURE_10GB.md    # 架构设计文档
└── requirements.txt            # 依赖列表
```

---

## 技术栈

| 组件 | 版本 | 用途 |
|------|------|------|
| Python | 3.11 | 运行环境 |
| Polars | 1.42.0 | 数据处理引擎（Rust 编写） |
| Pandas | 2.1.4 | 备选数据处理 |
| PyArrow | 24.0.0 | 列式存储支持 |

---

## 性能特点

- **Polars 懒加载**: 使用 `scan_csv` 延迟执行，优化内存使用
- **Arrow 列式存储**: 内存紧凑，比 Pandas 节省 30-70%
- **自动编码检测**: 尝试 UTF-8、GBK、Latin-1 等编码
- **错误容错**: 跳过损坏行，记录日志而非崩溃
- **并行处理**: Polars 自动利用多核 CPU
- **谓词下推**: 过滤条件推到扫描层，减少 I/O

---

## 扩展使用

### 并行处理大文件（10GB+）

```python
from src.parallel_processor import ParallelCSVProcessor
import polars as pl

# 方案 1: Polars 原生并行（推荐）
processor = ParallelCSVProcessor()
result = processor.process_with_polars_native(
    file_path="huge_file.csv",
    filter_expr=pl.col("value") > 100,
    group_by_cols=["category"],
    agg_exprs=[pl.col("value").sum().alias("total")]
)

# 方案 2: 手动多进程（需要自定义逻辑时）
processor = ParallelCSVProcessor(n_workers=4)
result = processor.process_file(
    file_path="huge_file.csv",
    output_path="result.csv"
)
```

### 加载大文件（分块处理）

```python
from src.loader import CSVLoader

loader = CSVLoader()
for chunk in loader.load_chunked("large_file.csv", chunk_size=50000):
    # 处理每个块
    process(chunk)
```

### 加载整个目录

```python
results = loader.load_directory("data/raw/", pattern="*.csv")
for filename, result in results.items():
    if result.success:
        print(f"{filename}: {result.rows_loaded} rows")
```

### 自定义列类型

```python
custom_columns = {
    "id": "int64",
    "name": "str",
    "category": "categorical",  # 节省内存
    "value": "float64",
    "date": "date",
    "score": "float64"
}
result = loader.load("data.csv", columns=custom_columns)
```
