from pyspark import pipelines as dp
import ast

literal_val = spark.conf.get("target_tables")
SOURCE_TABLE = spark.conf.get("source_table")

list_of_tables = ast.literal_eval(literal_val)
for table in list_of_tables:
  @dp.table(name = f'table_{table}')
  def target_table():
      df = spark.read.table(SOURCE_TABLE)
      return df