# Databricks notebook source
# MAGIC %md
# MAGIC **Batch loading and Stream loading source:**

# COMMAND ----------

# MAGIC %sql
# MAGIC Create table if not exists sdp_catalog.sdp_source.product
# MAGIC (
# MAGIC     id int,
# MAGIC     name string,
# MAGIC     category string,
# MAGIC     price double,
# MAGIC     stock int,
# MAGIC     sale_id int
# MAGIC );
# MAGIC
# MAGIC Insert Into sdp_catalog.sdp_source.product
# MAGIC values (1, 'iPhone', 'electronics', 999.99, 100, 1),
# MAGIC        (2, 'MacBook', 'electronics', 1999.99, 50, 1),
# MAGIC        (3, 'AirPods', 'electronics', 149.99, 200, 1),
# MAGIC        (4, 'T-Shirt', 'clothing', 19.99, 300, 2),
# MAGIC        (5, 'Jeans', 'clothing', 49.99, 150, 2),
# MAGIC        (6, 'Socks', 'Accessories', 4.99, 500, 2),
# MAGIC        (7, 'Shirt', 'clothing', 29.99, 250, 2),
# MAGIC        (8, 'Pants', 'clothing', 39.99, 200, 2),
# MAGIC        (9, 'Dress', 'clothing', 59.99, 100, 2),
# MAGIC        (10, 'Shoes', 'Accessories', 79.99, 150, 2);

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE sdp_catalog.sdp_source.product SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name');
# MAGIC Alter table sdp_catalog.sdp_source.product rename column id to  product_id;
# MAGIC

# COMMAND ----------

from pyspark.sql.functions import when, col
df = spark.read.table("sdp_catalog.sdp_source.product")
df = df.withColumn(
    "customer_id",
    when(col("id") == 1, 123)
    .when(col("id") == 2, 245)
    .when(col("id") == 3, 3445)
    .when(col("id") == 4, 456)
    .when(col("id") == 5, 56734)
    .when(col("id") == 6, 678)
    .when(col("id") == 7, 789)
    .when(col("id") == 8, 890)
    .when(col("id") == 9, 901)
    .when(col("id") == 10, 1011)
    .otherwise(col("customer_id"))   # keep existing value
)
df.write.mode("overwrite").saveAsTable("sdp_catalog.sdp_source.product")

# COMMAND ----------

# MAGIC %sql
# MAGIC Insert Into sdp_catalog.sdp_source.product
# MAGIC values (13, 'Spects', 'Accessories', 1999.99, 101, 1,455),
# MAGIC        (14, 'box', 'electronics', 999.99, 60, 1,2313)

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from sdp_catalog.sdp_source.product where product_id is null

# COMMAND ----------

# MAGIC %sql
# MAGIC update sdp_catalog.sdp_source.product set price = 15.99 where id = 6

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE EXTENDED sdp_catalog.target.src_sales;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from sdp_catalog.target.sales_cumulative

# COMMAND ----------

# MAGIC %md
# MAGIC **Append-only (Multi source to same target) Sources:**

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE sdp_catalog.sdp_source.sales_north 
# MAGIC (
# MAGIC   order_id INT, 
# MAGIC   product_id INT, 
# MAGIC   revenue FLOAT,
# MAGIC   date DATE,
# MAGIC   store_id INT
# MAGIC );
# MAGIC INSERT INTO sdp_catalog.sdp_source.sales_north
# MAGIC VALUES 
# MAGIC (1, 1001, 100.00, '2022-01-01', 1),
# MAGIC (2, 1002, 200.00, '2022-01-02', 2),
# MAGIC (3, 1003, 300.00, '2022-01-03', 3),
# MAGIC (4, 1004, 400.00, '2022-01-04', 4);
# MAGIC CREATE TABLE sdp_catalog.sdp_source.sales_south
# MAGIC (
# MAGIC   order_id INT, 
# MAGIC   product_id INT, 
# MAGIC   revenue FLOAT,
# MAGIC   date DATE,
# MAGIC   store_id INT
# MAGIC );
# MAGIC INSERT INTO sdp_catalog.sdp_source.sales_south
# MAGIC VALUES 
# MAGIC (5, 1001, 100.00, '2022-01-01', 1),
# MAGIC (6, 1002, 200.00, '2022-01-02', 2),
# MAGIC (7, 1003, 300.00, '2022-01-03', 3),
# MAGIC (8, 1004, 400.00, '2022-01-04', 4);

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from sdp_catalog.target.sales_all_regions

# COMMAND ----------

# MAGIC %md
# MAGIC **Auto CDC Source:**

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE sdp_catalog.sdp_source.product_cdc
# MAGIC (
# MAGIC   product_id INT, 
# MAGIC   product_name STRING, 
# MAGIC   category STRING,
# MAGIC   subcategory STRING,
# MAGIC   updated_at TIMESTAMP
# MAGIC );
# MAGIC INSERT INTO sdp_catalog.sdp_source.product_cdc
# MAGIC VALUES 
# MAGIC  (1001, 'Product1', 'Category1', 'Subcategory1', current_timestamp()),
# MAGIC  (1002, 'Product2', 'Category2', 'Subcategory2', current_timestamp()),
# MAGIC  (1003, 'Product3', 'Category3', 'Subcategory3', current_timestamp()),
# MAGIC  (1004, 'Product4', 'Category4', 'Subcategory4', current_timestamp()); 

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from sdp_catalog.sdp_source.product_cdc

# COMMAND ----------

# MAGIC %sql
# MAGIC /*Insert Into sdp_catalog.sdp_source.product_cdc values (1005, 'Product5', 'Category5', 'Subcategory5', current_timestamp()),
# MAGIC (1004, 'Product4', 'Category4', 'Subcategory4', current_timestamp());*/
# MAGIC Insert Into sdp_catalog.sdp_source.product_cdc values (1005, 'Product5', 'Category5', 'Subcategory_5', current_timestamp())

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from sdp_catalog.target.product_scd_1
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Auto CDC with Snapshot approach:**

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE sdp_catalog.sdp_source.product_cdc_snapshot
# MAGIC (
# MAGIC   product_id INT, 
# MAGIC   product_name STRING, 
# MAGIC   category STRING,
# MAGIC   subcategory STRING,
# MAGIC   updated_at TIMESTAMP
# MAGIC );
# MAGIC INSERT INTO sdp_catalog.sdp_source.product_cdc_snapshot
# MAGIC VALUES 
# MAGIC  (1001, 'Product1', 'Category1', 'Subcategory1', current_timestamp()),
# MAGIC  (1002, 'Product2', 'Category2', 'Subcategory2', current_timestamp()),
# MAGIC  (1003, 'Product3', 'Category3', 'Subcategory3', current_timestamp()),
# MAGIC  (1004, 'Product4', 'Category4', 'Subcategory4', current_timestamp());

# COMMAND ----------

# MAGIC %sql
# MAGIC Insert Into sdp_catalog.sdp_source.product_cdc_snapshot values (1005, 'Product5', 'Category5', 'Subcategory5', current_timestamp()),
# MAGIC (1004, 'Product4', 'Category4', 'Subcategory4', current_timestamp());
# MAGIC update sdp_catalog.sdp_source.product_cdc_snapshot set subcategory = 'Subcategory_5' where product_id = 1005

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from sdp_catalog.sdp_source.product_cdc_snapshot 
# MAGIC where product_id = 1004

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from sdp_catalog.sdp_source.product_cdc_snapshot
