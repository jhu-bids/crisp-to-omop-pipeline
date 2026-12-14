# Databricks notebook source
# MAGIC %sql
# MAGIC create database omop_vocab;

# COMMAND ----------

# MAGIC %sql
# MAGIC create database omop_vocab_20220909;

# COMMAND ----------

dbutils.fs.ls('/mnt/crisp-covid/athena/vocab_v50_20220909/')

# COMMAND ----------

# MAGIC %sh
# MAGIC unzip /dbfs/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT.zip

# COMMAND ----------

# MAGIC %sh
# MAGIC unzip /dbfs/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_RELATIONSHIP.zip

# COMMAND ----------

# MAGIC %sh
# MAGIC unzip /dbfs/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_ANCESTOR.zip

# COMMAND ----------

# MAGIC %sh
# MAGIC unzip /dbfs/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_SYNONYM.zip

# COMMAND ----------

# MAGIC %sh
# MAGIC unzip /dbfs/mnt/crisp-covid/athena/vocab_v50_20220909/DRUG_STRENGTH.zip

# COMMAND ----------

pwd()

# COMMAND ----------

dbutils.fs.ls("file:/databricks/driver")

# COMMAND ----------

dbutils.fs.mv("file:/databricks/driver/CONCEPT.csv", "dbfs:/mnt/crisp-covid/athena/vocab_v50_2022009/CONCEPT.csv")

# COMMAND ----------

dbutils.fs.mv("file:/databricks/driver/CONCEPT_RELATIONSHIP.csv", "dbfs:/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_RELATIONSHIP.csv")

# COMMAND ----------

dbutils.fs.cp("file:/databricks/driver/CONCEPT_SYNONYM.csv", "dbfs:/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_SYNONYM.csv")

# COMMAND ----------

dbutils.fs.cp("file:/databricks/driver/CONCEPT_ANCESTOR.csv", "dbfs:/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_ANCESTOR.csv")

# COMMAND ----------

dbutils.fs.cp("file:/databricks/driver/DRUG_STRENGTH.csv", "dbfs:/mnt/crisp-covid/athena/vocab_v50_20220909/DRUG_STRENGTH.csv")

# COMMAND ----------

dbutils.fs.rm("file:/databricks/driver/CONCEPT_ANCESTOR.csv")

# COMMAND ----------

dbutils.fs.cp('file:/databricks/driver/CONCEPT_ANCESTOR.csv', 'dbfs:/mnt/crisp-covid/athena/')

# COMMAND ----------

# MAGIC %sql
# MAGIC create database omop_vocab_20220204;

# COMMAND ----------

# MAGIC %sql
# MAGIC show databases;

# COMMAND ----------

spark.sql('use omop_vocab_20220909')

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

# DO RUN THIS CELL!!  Read OMOP vocabulary files 
file_location = "/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT.csv"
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

dbname= "omop_vocab_20220909"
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
dfConcept.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20220909/concept")


# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) as cnt from omop_vocab.concept
# MAGIC -- 6,659,048 -> 8,616,236 (9/12/2022)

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

# MAGIC %sql
# MAGIC select vocabulary_id,count(*) as cnt
# MAGIC from concept
# MAGIC group by vocabulary_id
# MAGIC order by count(*) desc;

# COMMAND ----------

# Read OMOP vocabulary files 
## read the csv files into the dataFrame
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

conceptPath = "/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_ANCESTOR.csv"
conceptAncestorDF=(spark.read.option("sep", "\t")
          .option("header", True)
          .option("inferSchema", True)
          .csv(conceptPath))
conceptAncestorDF.printSchema()
conceptAncestorDF.show()
display(conceptAncestorDF)

# COMMAND ----------

dbname= "omop_vocab_20220909"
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
conceptAncestorDF.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20220909/concept_ancestor")

# COMMAND ----------

# MAGIC %sql
# MAGIC /* Query the table */
# MAGIC select * from concept_ancestor limit 100;

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) as cnt from concept_ancestor
# MAGIC -- 78,373,757 -> 79,183,686

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

conceptClassPath = "/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_CLASS.csv"
conceptClassDF=(spark.read.option("sep", "\t")
          .option("header", True)
          .option("inferSchema", True)
          .csv(conceptClassPath))
conceptClassDF.printSchema()
conceptClassDF.show()
display(conceptClassDF)

# COMMAND ----------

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

conceptClassDF.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20220909/concept_class")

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

conceptCpt4Path = "/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_CPT4.csv"
conceptCpt4DF=(spark.read.option("sep", "\t") \
          .option("header", True) \
          ###.option("inferSchema", True)
          .schema(cpt4Schema)     \
          .csv(conceptCpt4Path))

# COMMAND ----------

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

conceptCpt4DF.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20220909/concept_cpt4")

# COMMAND ----------

from pyspark.sql.types import *
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# Read OMOP vocabulary files 
file_location = "/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_RELATIONSHIP.csv"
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

#conceptPath = "/mnt/crisp-covid/athena/vocab_v50_20220204/CONCEPT_RELATIONSHIP.csv"
df5=(spark.read.option("sep", "\t")
          .option("header", True)
          .schema(conceptRelationshipSchema)
          .csv(file_location))
df5.printSchema()
df5.show()
display(df5)

# COMMAND ----------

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
df5.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/omop_vocab_20220909/concept_relationship")

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) as cnt from concept_relationship
# MAGIC -- 42,774,236 -> 49,268,872 -> 59,351,888

# COMMAND ----------

### 1. read the data into dataframe
### CONCEPT_SYNONYM
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

conceptSynonymSchema = StructType([
  StructField("concept_id", IntegerType(), True),  
  StructField("concept_synonym_name", StringType(), True),
    StructField("language_concept_id", IntegerType(), True)
  ])
              
fPath = "/mnt/crisp-covid/athena/vocab_v50_20220909/CONCEPT_SYNONYM.csv"
df6=(spark.read.option("sep", "\t")
          .option("header", True)
          .schema(conceptSynonymSchema)
          .csv(fPath))
df6.printSchema()
df6.show()
display(df6)

# COMMAND ----------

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

tblPath = "/mnt/crisp-covid/omop_vocab_20220909/concept_synonym"

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df6.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tblPath)

# COMMAND ----------

# MAGIC %sql
# MAGIC /* check the data: 2,087,847 -> 2,202,436 -> 3,209,224 */
# MAGIC select count(*) as cnt from concept_synonym;

# COMMAND ----------

## 1. read the csv file into dataframe
## domain
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

fPath = "/mnt/crisp-covid/athena/vocab_v50_20220909/DOMAIN.csv"
df7=(spark.read.option("sep", "\t")
          .option("header", True)
          .option("inferSchema", True)
          .csv(fPath))
df7.printSchema()
df7.show()
display(df7)

# COMMAND ----------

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

tablePath = "/mnt/crisp-covid/omop_vocab_20220909/domain"
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df7.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tablePath)


# COMMAND ----------

### 1. read csv into df
### read the data into dataframe
### check the file path
### define the schema type and use te schema option
### dataframe 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
filePath = "/mnt/crisp-covid/athena/vocab_v50_20220909/DRUG_STRENGTH.csv"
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
tblPath = "/mnt/crisp-covid/omop_vocab_20220909/drug_strength"
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df8.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tblPath)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2,918,520 -> 2,920,095 -> 2,936,415
# MAGIC select count(*) as cnt from drug_strength;

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
filePath = "/mnt/crisp-covid/athena/vocab_v50_20220909/RELATIONSHIP.csv"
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

tablePath = "/mnt/crisp-covid/omop_vocab_20220909/relationship"

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df9.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tablePath)

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
filePath = "/mnt/crisp-covid/athena/vocab_v50_20220909/VOCABULARY.csv"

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

tablePath = "/mnt/crisp-covid/omop_vocab_20220909/vocabulary"

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df10.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save(tablePath)

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.concept

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.concept
# MAGIC select * from omop_vocab_20220909.concept

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.concept_ancestor

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.concept_ancestor
# MAGIC select * from omop_vocab_20220909.concept_ancestor

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.concept_class

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.concept_class
# MAGIC select * from omop_vocab_20220909.concept_class

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.concept_cpt4

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.concept_cpt4
# MAGIC select * from omop_vocab_20220909.concept_cpt4

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.concept_relationship

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.concept_relationship
# MAGIC select * from omop_vocab_20220909.concept_relationship

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.concept_synonym

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.concept_synonym
# MAGIC select * from omop_vocab_20220909.concept_synonym

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.domain

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.domain
# MAGIC select * from omop_vocab_20220909.domain

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.drug_strength

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.drug_strength
# MAGIC select * from omop_vocab_20220909.drug_strength

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.relationship

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.relationship
# MAGIC select * from omop_vocab_20220909.relationship

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from omop_vocab.vocabulary

# COMMAND ----------

# MAGIC %sql
# MAGIC insert into omop_vocab.vocabulary
# MAGIC select * from omop_vocab_20220909.vocabulary

# COMMAND ----------

spark.sql('use omop_vocab_20220909')

# COMMAND ----------

sc.getConf().getAll()

# COMMAND ----------

spark.conf.get("spark.sql.execution.arrow.enabled")

# COMMAND ----------

