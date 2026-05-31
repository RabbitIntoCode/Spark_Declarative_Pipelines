# Databricks notebook source
# MAGIC %md
# MAGIC **Case 1 :**
# MAGIC  
# MAGIC 1. Create a new SDP Batch loading pipeline from table in "sdp_soure" schema.
# MAGIC
# MAGIC 2. Update the source data to include nulls and the add transformation in pipeline to handle these nulls
# MAGIC
# MAGIC 3. Bring in a new column to the source table and see if the SDP goes for full batch load or incremental --> It does Batch load and refreshes the table
# MAGIC
# MAGIC 4. Update the table with new records to the source table and see if the SDP goes for full batch load or incremental --> here it applies incremental load strategy , In UI it shows all the records that are in table but internally it a only works on 2 newly added records using Incremental strategy.
# MAGIC
# MAGIC 5. Update the exixting data and check for the selected strategy now --> change price for id = 6 , It incrementally modified only that record in MV as well.
# MAGIC
# MAGIC 6. Currently Versioning is not directly supported for MV , We can find the pipeline or event runs for lineage tracking , need to register as a dbx table first and then use MV 
# MAGIC
# MAGIC Steaming will create delta tables in stream(readStream,writeStream) workloads only, but in batch loads even if we provide the decorator name as table it can take MV internally for performance
# MAGIC
# MAGIC | Decorator               | Result                          |
# MAGIC | ----------------------- | ------------------------------- |
# MAGIC | `@dp.table`             | may become MV                   |
# MAGIC | `@dp.materialized_view` | MV                              |
# MAGIC | `readStream` input      | tends to create streaming table |
# MAGIC | static batch query      | often optimized as MV           |
# MAGIC
# MAGIC We can create a MV on a streaming table but vice versa is not possible
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Case 2 :**
# MAGIC  
# MAGIC 1. Create a new SDP Streaming load pipeline from table in "sdp_soure" schema.
# MAGIC
# MAGIC 2. Update the source data to include nulls and the add transformation in pipeline to handle these nulls
# MAGIC
# MAGIC 3. Renamed an existing column to new name in the source table and see how steaming SDP implements it -->successfully renamed column in target as well
# MAGIC
# MAGIC 4. Update the table with new records to the source table --> it only processes these 2 records only once and applies incremental load strategy , In UI it shows only 2 records that are in table using Incremental strategy.
# MAGIC
# MAGIC 5. Update the exixting data and check for the selected strategy now --> change price for id = 6 , It incrementally modified only that record in streaming table as well.
# MAGIC
# MAGIC 6. As it creates delta tables versioning is supported.
# MAGIC
# MAGIC Steaming will create delta tables in stream(readStream,writeStream) workloads only, but in batch loads even if we provide the decorator name as table it can take MV internally for performance
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC **Case 3 :** 
# MAGIC Dealing with multiple sources --> Push data from 3 sources to same streaming table
# MAGIC
# MAGIC can be done uisng the `Append-Flow (@dp.append_flow)` --> Appends/routes the data from multiple sources to a single / same table.
# MAGIC
# MAGIC Two Ways : 
# MAGIC
# MAGIC 1. Create a transient Streaming tables in delta on top of each source and then then use append_flow to route data to single table
# MAGIC
# MAGIC 2. Directly push data from sources to one single table 

# COMMAND ----------

# MAGIC %md
# MAGIC **Case 4 :** 
# MAGIC To Deal with Change Data Capture (SCD Type 1 and Type 2) while inserting/ updating the records :
# MAGIC
# MAGIC Just `create_auto_cdc_flow` function can be used to handle all the insert and upsert required for SCD.
# MAGIC
# MAGIC It works best with Streaming tables , we can create a streaming table even for batch workloads in SDP
# MAGIC
# MAGIC in SDP/Lakeflow, create_auto_cdc_flow() is designed to work with streaming tables/flows internally, even if your source data arrives in batches.
# MAGIC
# MAGIC That does not mean your source must be real-time Kafka/EventHub streaming.
# MAGIC
# MAGIC For batch/incremental loads, Databricks still recommends creating a streaming table because:
# MAGIC
# MAGIC AUTO CDC framework is built on Structured Streaming semantics
# MAGIC it manages:
# MAGIC ordering
# MAGIC checkpoints
# MAGIC deduplication
# MAGIC state
# MAGIC incremental processing
# MAGIC
# MAGIC How it behaves :
# MAGIC
# MAGIC 1. When new record is inserted: New record is inserted in scd type 1 and 2
# MAGIC
# MAGIC 2. When same record is inserted again with same values at a different point of time: No record addition in scd type 1 and type 2
# MAGIC
# MAGIC 3. When same record is inserted again with different value at a different point of time: 
# MAGIC
# MAGIC scd type 1 --> same record with current id is updated directly no history tracking 
# MAGIC
# MAGIC scd type 2 --> the previous record will be populated with end_date indicating expired record and the new row will be added with the updated value and the end date will be null
# MAGIC
# MAGIC 4. When there is update in current record: Then `create_auto_cdc_flow` throws error as the change is due to an update statement , in this case use `create_auto_cdc_from_snapshot_flow` . In this approach it automatically captures all changes (inserts, updates, deletes) by comparing the current snapshot to the previous one, then applies them according to your SCD type!
# MAGIC
# MAGIC Here if we insert another row with same key , this fails as it focus on new insert , updates and deletes where as in auto_cdc it can solve this case but fails in update case and for delete case(need to explicitly set `apply_as_deletes = expr("operation = 'DELETE'")` for it to handle deletes).Choose correct method based on use case

# COMMAND ----------

# MAGIC %md
# MAGIC **Case 5 :** To implement quality checks on the data ingested from the source system
# MAGIC
# MAGIC Use Expectations: It is the rule that we enforce on the incoming data (Ex: col a should be unique, b should not have nulls) --can be created using a SQL condition.
# MAGIC
# MAGIC If data pass the rule then process data as usual(`dp.expect_all`) , If data fails the rule (Can either warn and proceed(`dp.expect_all`) , drop the unmatched records and continue processing(`dp.expect_all_or_drop`) or fail the whole process(`dp.expect_all_or_fail`))
# MAGIC
# MAGIC ![image_1779882000386.png](./image_1779882000386.png "image_1779882000386.png")
# MAGIC
# MAGIC In multiple expectation case , if all pass it continues with processing , even if any one of them is failed it goes to the action(warn,drop,fail) scenario
# MAGIC
# MAGIC **Important behavior:
# MAGIC for expect_all_of_fail:** 
# MAGIC
# MAGIC The pipeline fails when at least one violation exists
# MAGIC
# MAGIC You generally get:
# MAGIC
# MAGIC the failed expectation name(s)
# MAGIC
# MAGIC counts/metrics of failed rows
# MAGIC
# MAGIC You do not automatically get a full detailed list of every violating record in the error output
# MAGIC
# MAGIC | Method               | Pipeline fails? | Shows all bad rows automatically? |
# MAGIC | -------------------- | --------------- | --------------------------------- |
# MAGIC | `expect_all_or_fail` | Yes             | No                                |
# MAGIC | `expect_all`         | No              | Metrics only                      |
# MAGIC | Custom invalid table | Optional        | Yes(filter with expr)             |
# MAGIC
# MAGIC **custom logic :**
# MAGIC
# MAGIC valid_df = df.filter(expr(valid_condition))
# MAGIC
# MAGIC invalid_df = df.filter(f"NOT ({valid_condition})") 

# COMMAND ----------

# MAGIC %md
# MAGIC **Case 6:**
# MAGIC To add parameters instead of hardcoading table names
# MAGIC
# MAGIC 1. Add the params(table list) in the configulation.Will be stored in form of string list , To convert it into normal list use `literal_eval` function from `ast` module.
# MAGIC
# MAGIC 2. use these params in our code dynamically
# MAGIC
# MAGIC 3. use a For loop to iterate through these list of tables
