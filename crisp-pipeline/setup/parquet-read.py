# Databricks notebook source
#Read the contents of the mounted ADLS container
dbutils.fs.ls('/mnt/crisp-covid/sftp')

# COMMAND ----------

#Read the contents of the parquet file into a dataframe
df = spark.read.parquet('/mnt/crisp-covid/sftp/part-00000-tid-4629964553820115959-21762a5f-9a05-4098-9102-262f82c986c9-1360-1-c000.snappy.parquet')
display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC --#create a table from the parquet file
# MAGIC CREATE TABLE sampleParquet
# MAGIC USING parquet
# MAGIC OPTIONS (path "/mnt/crisp-covid/sftp/part-00000-tid-4629964553820115959-21762a5f-9a05-4098-9102-262f82c986c9-1360-1-c000.snappy.parquet")

# COMMAND ----------

# MAGIC %sql
# MAGIC --query that table in a sql frame instead
# MAGIC SELECT * from sampleParquet LIMIT 200;