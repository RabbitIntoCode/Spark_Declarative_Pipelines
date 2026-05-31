'''
from pyspark import pipelines as dp 
from pyspark.sql.functions import *
from pyspark.sql.window import Window

SOURCE_TABLE = spark.conf.get("source_table")
#Materialized view to cache source data
@dp.materialized_view(name = 'src_sales')
def src_sales():
    df = spark.read.table(SOURCE_TABLE)
    df = df.dropna(subset = ['product_id'])
    return df
#View to add the total cost for the product based on the stock purchased
@dp.temporary_view(name = 'sales_tv')
def sales_tv():
    df = spark.read.table('src_sales')
    df = df.withColumn('total_cost', col('price') * col('stock'))
    return df
#MV to find cumulative cost per cateegory
@dp.materialized_view(name = "sales_cumulative")
def sales_cumulative():
    df = spark.read.table('sales_tv')
    window_spec = Window.partitionBy("category").orderBy("total_cost")
    df = df.withColumn("cum_cost",sum("total_cost").over(window_spec))
    return df
    '''