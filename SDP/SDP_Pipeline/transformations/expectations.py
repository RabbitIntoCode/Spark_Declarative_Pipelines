'''
from pyspark import pipelines as dp
from pyspark.sql.functions import *

rules = {"rule 1": "product_id IS NOT NULL",
         "rule 2": "product_id RLIKE '^[0-9]+$'"}

#create streaming table for sdc type 1 with expectation
#dp.create_streaming_table("product_scd_1",dp.expect_all(rules))

#create table from source
@dp.table(name = 'prod_clean_table')
@dp.expect_all_or_fail(rules)
def product_clean():
    df = spark.readStream.table("sdp_catalog.sdp_source.product")
    return df
'''
