'''
from pyspark import pipelines as dp
from pyspark.sql.functions import *

#create streaming table for sdc type 1
dp.create_streaming_table("product_scd_1")

#create streaming table for sdc type 2
dp.create_streaming_table("product_scd_2")

#Create a transitent layer(view) from source
@dp.temporary_view(name = 'vw_product_cdc')
def product_cdc():
    df = spark.readStream.table("sdp_catalog.sdp_source.product_cdc")
    return df

#Apply scd type 2
dp.create_auto_cdc_flow(
    target = "product_scd_2",
    source = "vw_product_cdc",
    keys = ["product_id"],
    sequence_by = col("updated_at"),
    except_column_list = ["updated_at"],
    stored_as_scd_type = "2"
)

#Apply scd type 1
dp.create_auto_cdc_flow(
    target = "product_scd_1",
    source = "vw_product_cdc",
    keys = ["product_id"],
    sequence_by = col("updated_at"),
    except_column_list = ["updated_at"],
    stored_as_scd_type = "1"
)
'''