# Databricks notebook source
# MAGIC %md #Testing Queries for ICTR COVID Project 1-4-22
# MAGIC

# COMMAND ----------

# MAGIC %md ##Load SparkR and Retrieve Data
# MAGIC

# COMMAND ----------

# MAGIC %md Using the Databricks platform requires some familiarity with *SparkR* and its data structure.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load SparkR
library(SparkR)
#sparkR.session("omop_vocab_20210727")#This loads the current database?
#listTables("omop_vocab_20210727")#This is supposed to list available data in database

# COMMAND ----------

# MAGIC %md The *sql()* command pulls data from the spark database as a SparkDataFrame. This can be limiting because it handles a large volume that otherwise might not be usable as a typical R data.frame.

# COMMAND ----------

# DBTITLE 1,Use SQL to Pull Data
d1<-sql("SELECT * FROM omop_vocab_20210727.concept LIMIT 1000")
head(d1)

# COMMAND ----------

# MAGIC %md The structure of a *SparkDataFrame* is just like a regular data.frame, but it is really a connection to the database. This is why we cannot convert a *SparkDataFrame* to a data.frame without being able to load its entirety to an R object. This is the cause of the memory error when attempted.
# MAGIC

# COMMAND ----------

# DBTITLE 1,The SparkDataFrame
str(d1)
dim(d1)

# COMMAND ----------

# MAGIC %md Instead of attempting to pull everything from a SQL table, try using the SQL to narrow down the data of interest and/or perform the aggregation.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Pull SQL Aggregated Summary
d1<-sql("SELECT COUNT(DISTINCT(concept_id)),concept_class_id FROM omop_vocab_20210727.concept GROUP BY concept_class_id ORDER BY concept_class_id")
#smaller data are conformable to data.frame
d1<-as.data.frame(d1)
d1

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM omop_vocab_20210727.concept WHERE concept_class_id='ICD10 code' LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM omop_vocab_20210727.concept WHERE concept_class

# COMMAND ----------

# MAGIC %md ##Merging SQL Results
# MAGIC

# COMMAND ----------

# MAGIC %md Not unlike the applications built on OLDW, some keen familiarity with SQL and the data structures in your target database is necessary to adequately pull summary information. Writing to file is another matter, once the data are sufficiently merged and aggregated.
# MAGIC

# COMMAND ----------

d1<-sql("SELECT COUNT(DISTINCT(t1.concept_id)),t2.concept_class_name FROM omop_vocab_20210727.concept AS t1 
LEFT JOIN omop_vocab_20210727.concept_class AS t2 ON t2.concept_class_id=t1.concept_class_id 
WHERE t1.concept_class_id='Relationship' 
OR t1.concept_class_id='Race' 
OR t1.concept_class_id='Gender' 
GROUP BY t2.concept_class_name")
d1<-as.data.frame(d1)
d1

# COMMAND ----------

# MAGIC %md The above output roughly translates results to there being 60 unique concepts for the class 'Race', 640 for 'Relationship' and 8 for 'Gender'.
# MAGIC

# COMMAND ----------

# MAGIC %md ##Writing Files
# MAGIC

# COMMAND ----------

# MAGIC %md Some workspace is available for analytical notebooks and simple file storage. PHI is not permitted in these locations however.
# MAGIC

# COMMAND ----------

getwd()

# COMMAND ----------

# MAGIC %md You can set the working directory to the FileStore of Databricks, which allows web-based downloads for flat files. Again, these locations are for non-protected data.
# MAGIC

# COMMAND ----------

# DBTITLE 1,View Target Directory
#setwd("/")#root
#setwd("/dbfs/user/hive/warehouse/")#location of db
#setwd("/Workspace/Users/ckitche2@jh.edu/test")#does not point to my workspace...
#setwd("/dbfs/FileStore/tables")#set to FileStore location
dir("/dbfs/FileStore/tables")

# COMMAND ----------

# MAGIC %md Write a file to the FileStore location and test if it reads in ok.
# MAGIC

# COMMAND ----------

# DBTITLE 1,Write-Read Test
write.table(iris,"/dbfs/FileStore/tables/iris.csv",sep=",",col.names=T)
test<-read.csv("/dbfs/FileStore/tables/iris.csv",header=T)
head(test)

# COMMAND ----------

# MAGIC %md The file may be downloaded from the session url, using the following structure:
# MAGIC
# MAGIC https://[databricks-instance]/files/tables/iris.csv/?0=###
# MAGIC
# MAGIC You will need to copy the instance link from the Workspace menu, then edit the url to correspond to the FileStore structure the file is saved to, followed by the user key specified after ?o=

# COMMAND ----------

# MAGIC %md To read a file to Databricks, use the Import utility on the *Create* table tab to the left and import from your local machine. The file access is limited to your instance, but can be retrieved by anyone with the modified url created in the prior step.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # OMOP Export and Linkage

# COMMAND ----------

# MAGIC %md
# MAGIC ## Evaluating OMOP Tables
# MAGIC
# MAGIC For whatever reason, it is necessary to use SQL to query a list of tables in Databricks. Ideally, a corresponding sparkR sql() command in R would work. It just doesn't.

# COMMAND ----------

# DBTITLE 1,SQL Show Tables
# MAGIC %sql
# MAGIC SHOW TABLES IN omop_vocab_20210727

# COMMAND ----------

# MAGIC %md
# MAGIC It may remain helpful to explore the contents of each table in SQL. Returning the head of each table should provide clues to structure.

# COMMAND ----------

# DBTITLE 1,Concept Head
# MAGIC %sql
# MAGIC SELECT * FROM omop_vocab_20210727.concept LIMIT 10;

# COMMAND ----------

# DBTITLE 1,Select Concepts by Domain
# MAGIC %sql
# MAGIC SELECT distinct(concept_class_id),domain_id from omop_vocab_20210727.concept 
# MAGIC WHERE domain_id='Gender'
# MAGIC OR domain_id='Race' 
# MAGIC OR domain_id='Ethnicity' 
# MAGIC OR domain_id='Place of Service' 
# MAGIC OR domain_id='Payer' 
# MAGIC OR domain_id='Plan' 
# MAGIC OR domain_id='Condition' --dx tables
# MAGIC OR domain_id='Procedure' 
# MAGIC OR domain_id='Observation' --contains some cpt4
# MAGIC OR domain_id='Device' --contains some cpt4
# MAGIC OR domain_id='Provider'
# MAGIC OR domain_id='Drug' 
# MAGIC OR domain_id='Measurement' --includes most LOINC and labs, vitals
# MAGIC OR domain_id='Geography'  
# MAGIC OR domain_id='Type Concept' --included death and observation types
# MAGIC
# MAGIC ORDER BY domain_id;

# COMMAND ----------

# DBTITLE 1,Count of Concept IDs per Domain
# MAGIC %sql
# MAGIC SELECT * FROM omop_vocab_20210727.domain;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Demographics

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(distinct(t1.person_id)),t1.race_concept_id,t1.ethnicity_concept_id,t2.concept_name,t3.concept_name FROM crisp_sep2021.person t1 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t2 ON t2.concept_id=t1.race_concept_id 
# MAGIC LEFT JOIN omop_vocab_20210727.concept t3 ON t3.concept_id=t1.ethnicity_concept_id
# MAGIC GROUP BY t1.race_concept_id,t2.concept_name;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(distinct(t1.person_id)),count(t1.person_id) FROM crisp_sep2021.person t1;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Easy Way
# MAGIC %sql
# MAGIC SELECT count(distinct(t1.person_id)),t1.race_source_value FROM crisp_sep2021.person t1 
# MAGIC GROUP BY t1.race_source_value
# MAGIC ;

# COMMAND ----------

