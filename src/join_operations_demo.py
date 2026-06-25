import pandas as pd
import os

# 加载数据
base_path = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
data_path = os.path.join(base_path, 'data')

# 加载各个CSV文件
products_df = pd.read_csv(os.path.join(data_path, 'processed', 'processed_sample_data.csv'))
categories_df = pd.read_csv(os.path.join(data_path, 'raw', 'categories_detail.csv'))
suppliers_df = pd.read_csv(os.path.join(data_path, 'raw', 'suppliers.csv'))
sales_df = pd.read_csv(os.path.join(data_path, 'raw', 'sales_records.csv'))

print("=" * 60)
print("原始数据概览")
print("=" * 60)
print("\n产品数据:")
print(products_df.head())
print(f"\n产品数据形状: {products_df.shape}")

print("\n类别详情数据:")
print(categories_df.head())
print(f"\n类别详情数据形状: {categories_df.shape}")

print("\n供应商数据:")
print(suppliers_df.head())
print(f"\n供应商数据形状: {suppliers_df.shape}")

print("\n销售记录数据:")
print(sales_df.head())
print(f"\n销售记录数据形状: {sales_df.shape}")

print("\n" + "=" * 60)
print("1. INNER JOIN - 产品与类别详情")
print("=" * 60)
# 将产品的category列与类别详情的category_name列进行join
product_category_join = pd.merge(
    products_df,
    categories_df,
    left_on='category',
    right_on='category_name',
    how='inner'
)
print(product_category_join[['id', 'name', 'category', 'department', 'manager', 'budget']].head())
print(f"\nInner Join结果形状: {product_category_join.shape}")

print("\n" + "=" * 60)
print("2. LEFT JOIN - 所有产品及其供应商信息")
print("=" * 60)
# 产品左连接供应商（可能有些产品没有对应的供应商）
product_supplier_left = pd.merge(
    products_df,
    suppliers_df,
    left_on='category',
    right_on='product_category',
    how='left',
    suffixes=('_product', '_supplier')
)
print(product_supplier_left[['id', 'name', 'category', 'supplier_name', 'location', 'rating']].head(10))
print(f"\nLeft Join结果形状: {product_supplier_left.shape}")
print(f"没有供应商的产品数量: {product_supplier_left['supplier_name'].isna().sum()}")

print("\n" + "=" * 60)
print("3. RIGHT JOIN - 供应商及其产品")
print("=" * 60)
# 供应商右连接产品
supplier_product_right = pd.merge(
    products_df,
    suppliers_df,
    left_on='category',
    right_on='product_category',
    how='right',
    suffixes=('_product', '_supplier')
)
print(supplier_product_right[['supplier_id', 'supplier_name', 'product_category', 'name', 'category']].head(10))
print(f"\nRight Join结果形状: {supplier_product_right.shape}")

print("\n" + "=" * 60)
print("4. OUTER JOIN - 所有产品和所有供应商")
print("=" * 60)
product_supplier_outer = pd.merge(
    products_df,
    suppliers_df,
    left_on='category',
    right_on='product_category',
    how='outer',
    suffixes=('_product', '_supplier')
)
print(product_supplier_outer[['id', 'name', 'category', 'supplier_name', 'product_category']].head(12))
print(f"\nOuter Join结果形状: {product_supplier_outer.shape}")

print("\n" + "=" * 60)
print("5. 多表JOIN - 产品 + 类别 + 供应商 + 销售")
print("=" * 60)
# 首先将产品与类别join
product_category = pd.merge(
    products_df,
    categories_df,
    left_on='category',
    right_on='category_name',
    how='inner'
)

# 然后与供应商join
product_category_supplier = pd.merge(
    product_category,
    suppliers_df,
    left_on='category',
    right_on='product_category',
    how='left'
)

# 最后与销售记录join
# 需要将product_id与产品的id对应
sales_df['product_id'] = sales_df['product_id'].astype(int)
full_join = pd.merge(
    product_category_supplier,
    sales_df,
    left_on='id',
    right_on='product_id',
    how='inner'
)

print("完整JOIN结果的关键列:")
print(full_join[['name', 'category', 'department', 'supplier_name', 'sale_date', 
                 'quantity', 'total_price', 'region']].head(10))
print(f"\n完整JOIN结果形状: {full_join.shape}")

print("\n" + "=" * 60)
print("6. 聚合分析 - 按类别统计销售")
print("=" * 60)
category_sales = full_join.groupby('category').agg({
    'total_price': ['sum', 'mean', 'count'],
    'quantity': 'sum',
    'score': 'mean'
}).round(2)
print(category_sales)

print("\n" + "=" * 60)
print("7. 复杂过滤 - 高价值产品分析")
print("=" * 60)
high_value_products = full_join[
    (full_join['value'] > 100) & 
    (full_join['score'] > 85)
].groupby(['category', 'supplier_name']).agg({
    'total_price': 'sum',
    'quantity': 'sum',
    'sale_id': 'count'
}).rename(columns={'sale_id': 'sale_count'})
print(high_value_products)

print("\n" + "=" * 60)
print("8. 保存所有JOIN结果")
print("=" * 60)
output_path = os.path.join(data_path, 'processed')

# 1. INNER JOIN结果
product_category_join.to_csv(os.path.join(output_path, '1_inner_join_product_category.csv'), index=False)

# 2. LEFT JOIN结果
product_supplier_left.to_csv(os.path.join(output_path, '2_left_join_product_supplier.csv'), index=False)

# 3. RIGHT JOIN结果
supplier_product_right.to_csv(os.path.join(output_path, '3_right_join_supplier_product.csv'), index=False)

# 4. OUTER JOIN结果
product_supplier_outer.to_csv(os.path.join(output_path, '4_outer_join_product_supplier.csv'), index=False)

# 5. 多表JOIN结果
full_join.to_csv(os.path.join(output_path, '5_multi_table_full_join.csv'), index=False)

# 6. 聚合分析结果
category_sales.to_csv(os.path.join(output_path, '6_category_sales_aggregation.csv'))

# 7. 复杂过滤结果
high_value_products.to_csv(os.path.join(output_path, '7_high_value_products_filter.csv'))

print(f"所有结果已保存到 {output_path}")
print("- 1_inner_join_product_category.csv")
print("- 2_left_join_product_supplier.csv")
print("- 3_right_join_supplier_product.csv")
print("- 4_outer_join_product_supplier.csv")
print("- 5_multi_table_full_join.csv")
print("- 6_category_sales_aggregation.csv")
print("- 7_high_value_products_filter.csv")

print("\n" + "=" * 60)
print("演示完成！")
print("=" * 60)
