# Databricks notebook source
dbutils.widgets.text("databaseName", "", "CRISP database name")
databaseName=dbutils.widgets.get("databaseName")

# COMMAND ----------

dbutils.widgets.text("vocab", "", "OMOP vocab")
vocab=dbutils.widgets.get("vocab")

# COMMAND ----------

# MAGIC %sql
# MAGIC select  min(condition_start_date),max(condition_start_date) from ${databaseName}.condition_occurrence_domain_map

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select max(procedure_date) as max, min(procedure_date) as min_procedure_date from ${databaseName}.procedure_occurrence
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select max(drug_exposure_start_date) as max, min(drug_exposure_start_date) as minprocedure_date from ${databaseName}.drug_exposure
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(domain_id) from ${vocab}.domain 

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(concept_id) from ${vocab}.concept

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(concept_class_id) from ${vocab}.concept_class

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from omop_vocab_20230905.vocabulary where vocabulary_id='None'

# COMMAND ----------

