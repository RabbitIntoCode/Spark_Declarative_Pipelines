'''
from pyspark import pipelines as dp
from pyspark.sql.functions import *

#To create an empty streaming table to ingest data from diff sources into this
dp.create_streaming_table("sales_all_regions")

@dp.append_flow(target = "sales_all_regions")
def north_sales():
    df = spark.readStream.table("sdp_catalog.sdp_source.sales_north")
    return df

@dp.append_flow(target = "sales_all_regions")
def south_sales():
    df = spark.readStream.table("sdp_catalog.sdp_source.sales_south")
    return df
'''