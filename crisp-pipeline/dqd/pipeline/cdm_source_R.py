# Databricks notebook source
#### create cdm_source table for dqd
####
####
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="cdm_source"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  cdm_source_name string,
  cdm_source_abbreviation string,
  cdm_holder string,
  source_description string,
  source_documentation_reference string,
  cdm_etl_reference	string,
  source_release_date date,
  cdm_release_date date,
  cdm_version string,
  vocabulary_version string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")


# COMMAND ----------

# MAGIC %sql 
# MAGIC insert into crisp_apr2021.cdm_source
# MAGIC SELECT 'Maryland State Health Information Exchange Dataset' as cdm_source_name,
# MAGIC 'CRISP' as cdm_source_abbreviation, 
# MAGIC 'JHU' as cdm_holder, 
# MAGIC 'Maryland State COVID19 dataset' as source_description, 
# MAGIC 'https://crisphealth.org/resources/documents/' AS source_documentation_reference, 
# MAGIC 'https://ohdsi.github.io/CommonDataModel/cdm531.html' AS cdm_etl_reference,  
# MAGIC (select from_unixtime(unix_timestamp('04-26-2021', 'MM-dd-yyyy'))) as source_release_date,
# MAGIC (select from_unixtime(unix_timestamp('05-29-2021', 'MM-dd-yyyy'))) as cdm_release_date,
# MAGIC  'version 5.3.1' AS cdm_version, 
# MAGIC  'v5.0 20-APR-21' AS vocabulary_version;

# COMMAND ----------

# MAGIC %sql 
# MAGIC Select * from crisp_apr2021.cdm_source

# COMMAND ----------

