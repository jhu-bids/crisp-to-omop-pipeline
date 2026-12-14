# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the condition_occurrence and the observation Table, both of which use ICD10CM vocabularies as their sources.
# MAGIC
# MAGIC The specific features here are derived from past analyses on N3C. 
# MAGIC
# MAGIC To run for different label spaces, use Ctrl + Alt + F to replace all of the current schema and label space name being run with the new one. 
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 25 Nov 2022
# MAGIC
# MAGIC Runtime: A few minutes when using SQL on full CRISP condition data.
# MAGIC

# COMMAND ----------

# MAGIC %pip install openpyxl

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import os
import matplotlib.pyplot as plt
# import icd
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Schema name for pulling labels from and saving features to. 
schema_name = 'identify_long_cov_v2'
omop_schema_name = 'omop_vocab'
data_schema_name = 'crisp_jan2022_update'


# COMMAND ----------

# Get filtered condition data tables.

labels = spark.table(schema_name + '.labels').select('person_id', 'obs_start', 'obs_end', 'init_covid_date')
# display(labels)

conc = spark.table(omop_schema_name + '.concept').select('concept_code', 'concept_id')
# display(conc)

cond = spark.table(data_schema_name + '.condition_occurrence').select('person_id', 'condition_start_date', 'condition_concept_id', 'condition_concept_name') 
# display(cond)

obs = spark.table(data_schema_name + '.observation').select('person_id', 'observation_date', 'observation_concept_id', 'observation_concept_name') 
# display(obs)

# COMMAND ----------

# Get filtered condition/observation data and combine it. 
filt_cond = cond.join(labels, on='person_id', how='left')
filt_cond = filt_cond.where((col('condition_start_date') >= col('obs_start')) & (col('condition_start_date') <= col('obs_end')))
print(filt_cond.count())
display(filt_cond)

filt_obs = obs.join(labels, on='person_id', how='left')
filt_obs = filt_obs.where((col('observation_date') >= col('obs_start')) & (col('observation_date') <= col('obs_end')))
filt_obs = filt_obs.withColumnRenamed('observation_date', 'condition_start_date')
filt_obs = filt_obs.withColumnRenamed('observation_concept_id', 'condition_concept_id')
filt_obs = filt_obs.withColumnRenamed('observation_concept_name', 'condition_concept_name')
print(filt_obs.count())
display(filt_obs)

filt_all = filt_obs.union(filt_cond)
filt_all = filt_all.join(conc.withColumnRenamed('concept_id','condition_concept_id'), on='condition_concept_id', how='left')
print(filt_all.count())
display(filt_all)

# COMMAND ----------

# Apply roll up. 
roll_up = pd.read_excel('/dbfs/FileStore/tables/Kirby/condition_concept_name_diagnosis_rollup.xlsx')
roll_up = spark.createDataFrame(roll_up)
# display(roll_up)
roll_up = filt_all.join(roll_up, on='condition_concept_name', how='left')

# Drop excluded conditions.
roll_up = roll_up.where(col('high_level_condition') != 'EXCLUDE')
roll_up = roll_up.where(col('high_level_condition').isNotNull())
display(roll_up)

# Save off condition rollup with SNOMED codes. 
roll_up_for_export = roll_up.select('condition_concept_name', 'high_level_condition', 'concept_code').distinct()
display(roll_up_for_export)


# COMMAND ----------

# Count up instances of each diagnosis per patient before covid, afterwards, and generate flags for having it before, only after, and more in the post period. 

# Get all the unique conditions. 
# unique_conds = roll_up.select('high_level_condition').unique().toPandas()['high_level_condition']

# For each condition, mark if it's before or after initial covid date. 
roll_up = roll_up.withColumn('pre_dx_count', (col('condition_start_date') < col('init_covid_date')).cast('integer'))
roll_up = roll_up.withColumn('post_dx_count', (col('condition_start_date') >= col('init_covid_date')).cast('integer'))

# For each one, count up the number pre and post counts.
roll_up = roll_up.select('person_id', 'obs_end', 'high_level_condition', 'pre_dx_count', 'post_dx_count')
roll_up = roll_up.groupBy('person_id', 'obs_end', 'high_level_condition').sum()
roll_up = roll_up.withColumnRenamed('sum(pre_dx_count)', 'pre_dx_count').withColumnRenamed('sum(post_dx_count)', 'post_dx_count')
roll_up = roll_up.drop('sum(person_id)')
display(roll_up)

# Save off pre and post dx count to add back in later. 
dx_totals = roll_up.select('person_id', 'obs_end', 'pre_dx_count', 'post_dx_count')
dx_totals = roll_up.groupBy('person_id', 'obs_end').agg(sum('pre_dx_count').alias('pre_dx_count'),
                                                       sum('post_dx_count').alias('post_dx_count'))
print(dx_totals)
display(dx_totals)

# Define greater in post, only in post, anytime flags. 
roll_up = roll_up.withColumn('greater_in_post', (col('post_dx_count') > col('pre_dx_count')).cast('integer'))
roll_up = roll_up.withColumn('only_in_post', ((col('post_dx_count') > 0) & (col('pre_dx_count') == 0)).cast('integer'))
roll_up = roll_up.withColumn('anytime', ((col('post_dx_count') > 0) | (col('pre_dx_count') > 0)).cast('integer'))

# Rename without spaces nor punctuation and make it all lower case.
roll_up = roll_up.withColumn("high_level_condition", lower(regexp_replace(roll_up["high_level_condition"], "[^A-Za-z_0-9]", "_" )))

# make the conditions the columns, and the maximum value (max = 1) of the diagnosis as the value
roll_up = roll_up.groupby("person_id", "obs_end").pivot("high_level_condition").agg(max('anytime').alias('anytime'), 
                                                                                    max("greater_in_post").alias("greater_in_post"), 
                                                                                    max("only_in_post").alias("only_in_post") )

# Tack back on all samples and impute no diagnoses = 0 for features.
roll_up = labels.select('person_id', 'obs_end').join(roll_up, on=['person_id', 'obs_end'], how='left')
roll_up = roll_up.join(dx_totals, on=['person_id', 'obs_end'], how='left')
roll_up = roll_up.fillna(0)
print(roll_up.count())
display(roll_up)

# Find proportion of samples with diagnosis category documented
feat_prop = roll_up.drop('person_id', 'obs_end')
feat_prop = feat_prop.select(*[mean(col_name).alias(col_name) for col_name in feat_prop.columns])
display(feat_prop)

# Save off result into table. 
roll_up.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.n3c_diag_feat')
display(roll_up)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE identify_long_cov.elix_feat;
# MAGIC