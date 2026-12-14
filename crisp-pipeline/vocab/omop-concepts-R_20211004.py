# Databricks notebook source
dbutils.fs.ls('/mnt/crisp-covid/athena/vocab_v50_20211004/')

# COMMAND ----------

# MAGIC %sh
# MAGIC unzip /dbfs/mnt/crisp-covid/athena/vocab_v50_20211004/CONCEPT.zip

# COMMAND ----------

pwd()

# COMMAND ----------

dbutils.fs.mv("file:/databricks/driver/CONCEPT.csv", "dbfs:/mnt/crisp-covid/athena/vocab_v50_20211004/CONCEPT.csv")

# COMMAND ----------

dbutils.fs.ls('/mnt/crisp-covid/athena/vocab_v50_20211004/')

# COMMAND ----------

# MAGIC %sql
# MAGIC show databases;

# COMMAND ----------

spark.sql('use omop_vocab_20211004')

# COMMAND ----------

# create schema
from pyspark.sql.types import *
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
conceptSchema = StructType([
  StructField("concept_id", IntegerType(), True),  
  StructField("concept_name", StringType(), True),  
  StructField("domain_id", StringType(), True),
  StructField("vocabulary_id", StringType(), True),
  StructField("concept_class_id", StringType(), True),
  StructField("standard_concept", StringType(), True), 
  StructField("concept_code", StringType(), True),
  StructField("valid_start_date", DateType(), True),
  StructField("valid_end_date", DateType(), True),
  StructField("invalid_reason", StringType(), True)
])

# COMMAND ----------

# DO NOT RUN THIS CELL!!  Read OMOP vocabulary files 
file_location = "/mnt/crisp-covid/athena/vocab_v50_20211004/CONCEPT.csv"
file_type = "csv"
# CSV options
infer_schema = "true"
first_row_is_header = "true"
delimiter = "\t"

# The applied options are for CSV files. For other file types, these will be ignored.
dfConcept = spark.read.format(file_type) \
  .schema(conceptSchema) \
  .option("header", first_row_is_header) \
  .option("sep", delimiter) \
  .load(file_location)

display(dfConcept)

# COMMAND ----------

dbname= "omop_vocab_20211004"
path="crisp-covid/{}".format(dbname)
tablename="concept"
## db is already created
###spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
concept_id int,
concept_name string,
domain_id	string,
vocabulary_id	string,
concept_class_id string,
standard_concept string,
concept_code string,
valid_start_date Date,
valid_end_date	Date,
invalid_reason	string,
run_timeStamp timestamp
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

# persist at common location where we can referece from the dataset pipeline
# With this registered as a temp view, it will only be available to this particular notebook. If you'd like other users to be able to query this table, you can also create a table from the DataFrame.
# Once saved, this table will persist across cluster restarts as well as allow various users across different notebooks to query this data.
# To do so, choose your table name and uncomment the bottom line.

permanent_table_name = "CONCEPT"
#df.write.format("parquet").saveAsTable(permanent_table_name)
dfConcept.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20211004/concept")


# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) as cnt from concept

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from concept where concept_id = 40903595

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_omop_3.concept where concept_id = 40903595

# COMMAND ----------

# MAGIC %sql
# MAGIC select domain_id,vocabulary_id,count(*) as cnt
# MAGIC from concept
# MAGIC where standard_concept='S'
# MAGIC group by domain_id,vocabulary_id
# MAGIC order by domain_id,vocabulary_id;

# COMMAND ----------

# Read OMOP vocabulary files 
## read the csv files into the dataFrame
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

conceptPath = "/mnt/crisp-covid/athena/vocab_v50_20210727/CONCEPT_ANCESTOR.csv"
conceptAncestorDF=(spark.read.option("sep", "\t")
          .option("header", True)
          .option("inferSchema", True)
          .csv(conceptPath))
conceptAncestorDF.printSchema()
conceptAncestorDF.show()
display(conceptAncestorDF)


# COMMAND ----------

## create a tempview 
temp_table_name = "viewConceptAncestor"
conceptAncestorDF.createOrReplaceTempView(temp_table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC /* Query the created temp table in a SQL cell */
# MAGIC select * from viewConceptAncestor

# COMMAND ----------

dbname= "omop_vocab_20210727"
path="crisp-covid/{}".format(dbname)
tablename="concept_ancestor"
## db is already created
###spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
ancestor_concept_id int,
descendant_concept_id int,
min_levels_of_separation int,
max_levels_of_separation int,
run_timeStamp timestamp
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

##persist data loaded in the dataframe
conceptAncestorDF.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20210727/concept_ancestor")

# COMMAND ----------

# MAGIC %sql
# MAGIC /* Query the table */
# MAGIC select * from omop_vocab_20210608.concept_ancestor

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) as cnt from omop_vocab_20210727.concept_ancestor

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

conceptClassPath = "/mnt/crisp-covid/athena/vocab_v50_20211004/CONCEPT_CLASS.csv"
conceptClassDF=(spark.read.option("sep", "\t")
          .option("header", True)
          .option("inferSchema", True)
          .csv(conceptClassPath))
conceptClassDF.printSchema()
conceptClassDF.show()
display(conceptClassDF)

# COMMAND ----------

dbname= "omop_vocab_20211004"
path="crisp-covid/{}".format(dbname)
tablename="concept_class"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
concept_class_id string,
concept_class_name string,
concept_class_concept_id int,
run_timeStamp timestamp
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

conceptClassDF.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20211004/concept_class")

# COMMAND ----------

from pyspark.sql.types import *
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

cpt4Schema = StructType([
  StructField("concept_id", IntegerType(), True), 
  StructField("concept_name", StringType(), True),
  StructField("domain_id", StringType(), True),
  StructField("vocabulary_id", StringType(), True),
  StructField("concept_class_id", StringType(), True),
  StructField("standard_concept", StringType(), True),
  StructField("concept_code", StringType(), True),
  StructField("valid_start_date", DateType(), True),
  StructField("valid_end_date", DateType(), True),
  StructField("invalid_reason", StringType(), True)
])

conceptCpt4Path = "/mnt/crisp-covid/athena/vocab_v50_20210727/CONCEPT_CPT4.csv"
conceptCpt4DF=(spark.read.option("sep", "\t") \
          .option("header", True) \
          ###.option("inferSchema", True)
          .schema(cpt4Schema)     \
          .csv(conceptCpt4Path))

# COMMAND ----------

dbname= "omop_vocab_20211004"
path="crisp-covid/{}".format(dbname)
tablename="concept_cpt4"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
concept_id int,
concept_name string,
domain_id string,
vocabulary_id string,
concept_class_id string,
standard_concept string,
concept_code string,
valid_start_date date,
valid_end_date date,
invalid_reason string,
run_timeStamp timestamp
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

conceptCpt4DF.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20210727/concept_cpt4")

# COMMAND ----------

from pyspark.sql.types import *
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# Read OMOP vocabulary files 
file_location = "/mnt/crisp-covid/athena/vocab_v50_20210727/CONCEPT_RELATIONSHIP.csv"
file_type = "csv"
# CSV options
infer_schema = "true"
first_row_is_header = "true"
delimiter = "\t"

conceptRelationshipSchema = StructType([
  StructField("concept_id_1", IntegerType(), True),  
  StructField("concept_id_2", IntegerType(), True),  
  StructField("relationship_id", StringType(), True),
  StructField("valid_start_date", DateType(), True),
  StructField("valid_end_date", DateType(), True), 
  StructField("invalid_reason", StringType(), True)
])
# The applied options are for CSV files. For other file types, these will be ignored.
### CONCEPT_RELATIONSHIP

conceptPath = "/mnt/crisp-covid/athena/vocab_v50_20210727/CONCEPT_RELATIONSHIP.csv"
df5=(spark.read.option("sep", "\t")
          .option("header", True)
          .schema(conceptRelationshipSchema)
          .csv(conceptPath))
df5.printSchema()
df5.show()
display(df5)

# COMMAND ----------

from pyspark.sql.types import LongType, StringType, StructType, StructField

# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
temp_table_name = "viewConceptRelationship"
df5.createOrReplaceTempView(temp_table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from `viewConceptRelationship`

# COMMAND ----------

dbname= "omop_vocab_20210727"
path="crisp-covid/{}".format(dbname)
tablename="concept_relationship"
## db is already created
###spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
concept_id_1 int,
concept_id_2 int,
relationship_id string,
valid_start_date date,
valid_end_date date,
invalid_reason string
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

### 3. save the data to the table 
## We created a table from the DataFrame. Save so that this table will persist across clusters and allow users across different notebooks to query this data. 

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df5.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20210727/concept_relationship")

# COMMAND ----------

# MAGIC %sql 
# MAGIC select  * from omop_vocab_20210608.concept_relationship

# COMMAND ----------

### 1. read the data into dataframe
### CONCEPT_SYNONYM
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

conceptSynonymSchema = StructType([
  StructField("concept_id", IntegerType(), True),  
  StructField("concept_synonym_name", StringType(), True),
    StructField("language_concept_id", IntegerType(), True)
  ])
              
fPath = "/mnt/crisp-covid/athena/vocab_v50_20210727/CONCEPT_SYNONYM.csv"
df6=(spark.read.option("sep", "\t")
          .option("header", True)
          .schema(conceptSynonymSchema)
          .csv(fPath))
df6.printSchema()
df6.show()
display(df6)

# COMMAND ----------

from pyspark.sql.types import LongType, StringType, StructType, StructField

# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
temp_table_name = "viewConceptSynonym"
df5.createOrReplaceTempView(temp_table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from `viewConceptSynonym`

# COMMAND ----------

dbname= "omop_vocab_20210727"
path="crisp-covid/{}".format(dbname)
tablename="concept_synonym"
## db is already created
###spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
concept_id int,
concept_synonym_name string,
language_concept_id int
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

#3. persist the data into the table
## We created a table from the DataFrame. Save so that this table will persist across clusters and allow users across different notebooks to query this data. 
## update df name and update tablePath

tblPath = "/mnt/crisp-covid/omop_vocab_20210727/concept_synonym"

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df6.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tblPath)

# COMMAND ----------

# MAGIC %sql
# MAGIC /* check the data */
# MAGIC select * from omop_vocab_20210608.concept_synonym

# COMMAND ----------

## 1. read the csv file into dataframe
## domain
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

fPath = "/mnt/crisp-covid/athena/vocab_v50_20211004/DOMAIN.csv"
df7=(spark.read.option("sep", "\t")
          .option("header", True)
          .option("inferSchema", True)
          .csv(fPath))
df7.printSchema()
df7.show()
display(df7)

# COMMAND ----------

dbname= "omop_vocab_20211004"
path="crisp-covid/{}".format(dbname)
tablename="domain"
## db is already created
###spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
domain_id string,
domain_name string,
domain_concept_id int
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

tablePath = "/mnt/crisp-covid/omop_vocab_20211004/domain"
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df7.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tablePath)


# COMMAND ----------

### 1. read csv into df
### read the data into dataframe
### check the file path
### define the schema type and use te schema option
### dataframe 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
filePath = "/mnt/crisp-covid/athena/vocab_v50_20210727/DRUG_STRENGTH.csv"
drugStrenghSchema = StructType([
  StructField("drug_concept_id", IntegerType(), True),  
  StructField("ingredient_concept_id", IntegerType(), True), 
  StructField("amount_value", DoubleType(), True), 
  StructField("amount_unit_concept_id", IntegerType(), True),
  StructField("numerator_value", DoubleType(), True),
  StructField("numerator_unit_concept_id", IntegerType(), True),
  StructField("denominator_value", DoubleType(), True),
  StructField("denominator_unit_concept_id", IntegerType(), True),
  StructField("box_size", IntegerType(), True),
  StructField("valid_start_date", DateType(), True),
  StructField("valid_end_date", DateType(), True),
  StructField("invalid_reason", StringType(), True)
  ])

df8=(spark.read.option("sep", "\t").option("header", True).schema(drugStrenghSchema).csv(filePath))
df8.printSchema()
df8.show()
display(df8)

# COMMAND ----------

from pyspark.sql.types import LongType, StringType, StructType, StructField

# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
temp_table_name = "viewDrugStrength"
df8.createOrReplaceTempView(temp_table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from viewDrugStrength

# COMMAND ----------

dbname= "omop_vocab_20210727"
path="crisp-covid/{}".format(dbname)
tablename="drug_strength"
## db is already created
###spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
drug_concept_id int,
ingredient_concept_id int,
amount_value double,
amount_unit_concept_id int,
numerator_value double,
numerator_unit_concept_id int,
denominator_value double,
denominator_unit_concept_id int,
box_size int,
valid_start_date date,
valid_end_date date,
invalid_reason string
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

## persist data to the table for reference from other notebooks
tblPath = "/mnt/crisp-covid/omop_vocab_20210727/drug_strength"
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df8.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tblPath)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from omop_vocab_20210608.drug_strength;

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
filePath = "/mnt/crisp-covid/athena/vocab_v50_20211004/RELATIONSHIP.csv"
schema9 = StructType([
  StructField("relationship_id", StringType(), True),
  StructField("relationship_name", StringType(), True),
  StructField("is_hierarchical", StringType(), True),
  StructField("defines_ancestry", StringType(), True),
  StructField("reverse_relationship_id", StringType(), True),
  StructField("relationship_concept_id", IntegerType(), True)
])

df9=(spark.read.option("sep", "\t").option("header", True).schema(schema9).csv(filePath))
df9.printSchema()
df9.show()
display(df9)

# COMMAND ----------

dbname= "omop_vocab_20211004"
path="crisp-covid/{}".format(dbname)
tablename="relationship"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
relationship_id string,
relationship_name string,
is_hierarchical string,
defines_ancestry string,
reverse_relationship_id string,
relationship_concept_id int
)  
using delta
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

tablePath = "/mnt/crisp-covid/omop_vocab_20211004/relationship"

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df9.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tablePath)

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
filePath = "/mnt/crisp-covid/athena/vocab_v50_20211004/VOCABULARY.csv"

schema10 = StructType([
  StructField("vocabulary_id", StringType(), True),
  StructField("vocabulary_name", StringType(), True),
  StructField("vocabulary_reference", StringType(), True),
  StructField("vocabulary_version", StringType(), True),
  StructField("vocabulary_concept_id", IntegerType(), True)
])

df10=(spark.read.option("sep", "\t").option("header", True).schema(schema10).csv(filePath))
df10.printSchema()
df10.show()
display(df10)

# COMMAND ----------

dbname= "omop_vocab_20211004"
path="crisp-covid/{}".format(dbname)
tablename="vocabulary"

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

tablePath = "/mnt/crisp-covid/omop_vocab_20211004/vocabulary"

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df10.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tablePath)

# COMMAND ----------

sc.getConf().getAll()

# COMMAND ----------

spark.conf.get("spark.sql.execution.arrow.enabled")

# COMMAND ----------

