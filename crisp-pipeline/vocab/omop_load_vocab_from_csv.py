# Databricks notebook source
dbutils.fs.ls('/mnt/crisp-covid/athena/vocab_v50_20211004/')

# COMMAND ----------

# define variables for all
from pyspark.sql.types import *
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

dbname= "omop_vocab_20211004"
path="crisp-covid/{}".format(dbname)
dbpath = "/mnt/crisp-covid/" + dbname
filepath = "/mnt/crisp-covid/athena/vocab_v50_20211004/"

# COMMAND ----------

tablename="vocabulary"
schema10 = StructType([
  StructField("vocabulary_id", StringType(), True),
  StructField("vocabulary_name", StringType(), True),
  StructField("vocabulary_reference", StringType(), True),
  StructField("vocabulary_version", StringType(), True),
  StructField("vocabulary_concept_id", IntegerType(), True)
])

# COMMAND ----------

thisPath = filepath + "VOCABULARY.csv"
df10=(spark.read.option("sep", "\t").option("header", True).schema(schema10).csv(thisPath))
#df10.printSchema()
#df10.show()
#display(df10)

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  vocabulary_id string,
  vocabulary_name string,
  vocabulary_reference string,
  vocabulary_version string,
  vocabulary_concept_id int
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

tablePath = dbpath + "/" + tablename
df10.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tablePath)

# COMMAND ----------

