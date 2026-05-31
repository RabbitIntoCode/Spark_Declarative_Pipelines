'''
from pyspark import pipelines as dp 
from pyspark.sql.functions import *
from pyspark.sql.window import Window

source_table = spark.conf.get("source_table")

#Materialized view to cache source data
@dp.table(name = 'src_sales_stream')
def src_sales_stream():
    df = spark.readStream.table(source_table)
    df = df.dropna(subset = ['product_id'])
    return df
#View to add the total cost for the product based on the stock purchased
@dp.table(name = 'sales_stream')
def sales_stream():
    df = spark.readStream.table('src_sales_stream')
    df = df.withColumn('total_cost', col('price') * col('stock'))
    return df
#MV to find cumulative cost per cateegory
@dp.materialized_view(name = "sales_cumulative_stream")
def sales_cumulative_stream():
    df = spark.read.table('sales_stream')
    window_spec = Window.partitionBy("category").orderBy("total_cost")
    df = df.withColumn("cum_cost",sum("total_cost").over(window_spec))
    return df
'''