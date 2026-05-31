'''
from pyspark import pipelines as dp
from pyspark.sql.functions import *

#create streaming table for scd type 1
dp.create_streaming_table("product_scd_1_snapshot")

#create streaming table for sdc type 2
dp.create_streaming_table("product_scd_2_snapshot")

#Create a materialized view for snapshot source (refreshed periodically)
@dp.materialized_view(name = 'vw_product_snapshot')
def product_snapshot():
    return spark.read.table("sdp_catalog.sdp_source.product_cdc_snapshot")

#Apply scd type 2 from snapshot (compares current vs previous snapshot to detect changes)
dp.create_auto_cdc_from_snapshot_flow(
    target = "product_scd_2_snapshot",
    source = "vw_product_snapshot",
    keys = ["product_id"],
    stored_as_scd_type = 2
)

#Apply scd type 1 from snapshot (compares current vs previous snapshot to detect changes)
dp.create_auto_cdc_from_snapshot_flow(
    target = "product_scd_1_snapshot",
    source = "vw_product_snapshot",
    keys = ["product_id"],
    stored_as_scd_type = 1
)
'''