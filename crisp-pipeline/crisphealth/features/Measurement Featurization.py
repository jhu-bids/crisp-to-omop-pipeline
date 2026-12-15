# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the measurement Table.
# MAGIC
# MAGIC It uses the LOINC Complete Groupings made by the LOINC group, available at https://loinc.org/groups/#:~:text=A%20LOINC%20Group%20is%20sets,file%20to%20evolve%20over%20time.
# MAGIC Use the GroupLoincTerms file to find the relevant LOINC Codes for each group, and the Group file to find the names of each group. Most groups aren't useful so just took the top 50 most common, as determined in the Measurement Table Characterization. 
# MAGIC  
# MAGIC Features: binary flag for whether certain measurements were taken and counts of those measurements. 
# MAGIC
# MAGIC Future features: time since measurement? Results of measurements, if allowed from data types?
# MAGIC
# MAGIC To run for different label spaces, replace all the current schema being run with the new one in the third cell.
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 25 Apr 2022
# MAGIC
# MAGIC Runtime: 5 min
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Schema to save off feature data to and pull labels from. 
schema_name = 'identify_long_cov_v2'
data_schema_name = 'crisp_jan2022_update'
omop_schema_name = 'omop_vocab'

# Data imports. 
meas = spark.table(data_schema_name + '.measurement').select('person_id', 'measurement_source_concept_id', 'measurement_date')

# Load in relevant concept_ids and concept_codes.
concepts = spark.table(omop_schema_name + '.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')

# Attach vocabulary info.
meas = meas.join(concepts.withColumnRenamed('concept_id', 'measurement_source_concept_id'), on = 'measurement_source_concept_id', how = 'left')

display(meas)

# COMMAND ----------

# Just get the relevant measurement data to your labels. 
# implement Point in interval range join for efficiency?

labels = spark.table(schema_name + '.labels').select('person_id', 'obs_start', 'obs_end')
meas_data = meas.join(labels, on = 'person_id', how = 'right')
# display(meas_data)
meas_data = meas_data.where( ( col('measurement_date') >= col('obs_start') ) & ( col('measurement_date') <= col('obs_end') ) )

# Using the LOINC Complete Groupings made by the LOINC group, available at https://loinc.org/groups/#:~:text=A%20LOINC%20Group%20is%20sets,file%20to%20evolve%20over%20time.

# Get the top 50 LOINC Groups for featurization, found in the Measurement Table Characterization Notebook. 
groups = spark.table('default.top_50_loinc_groups')
meas_data = meas_data.join(groups.withColumnRenamed('LoincNumber', 'concept_code'), on = 'concept_code', how = 'inner')
# display(meas_data.orderBy('person_id','obs_end'))

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

# Get LOINC Groupings as iterable. 
unique_groups = groups.toPandas()['GroupId'].drop_duplicates()
# print(unique_groups)

# Make a column for each LOING Group that indicates if that row was that LOING grouping's code. 
for group_id in unique_groups:
  meas_data = meas_data.withColumn('loinc_group_' + group_id + '_flag', ( col('GroupId') == group_id).cast('integer') )
  
display(meas_data.orderBy('person_id','obs_end', 'GroupId'))

# Drop columns no longer needed.
meas_data = meas_data.drop('concept_code', 'measurement_source_concept_id', 'measurement_date', 'concept_name', 'vocabulary_id', 'obs_start', 
                          'GroupId', 'Group')

# Get the sum per sample of the columns to indicate how many of that measurement they had in the obs window. 
meas_data_counts = meas_data.groupby(['person_id', 'obs_end']).sum()
meas_data_counts = meas_data_counts.drop('sum(person_id)')
# Rename columns without count( ), and append it to the end. 
for name in meas_data_counts.schema.names:
  meas_data_counts = meas_data_counts.withColumnRenamed(name, name.replace('sum(', ''))
for name in meas_data_counts.schema.names:
  meas_data_counts = meas_data_counts.withColumnRenamed(name, name.replace(')', ''))
for name in meas_data_counts.schema.names:
  meas_data_counts = meas_data_counts.withColumnRenamed(name, name.replace('_flag', '_counts'))
display(meas_data_counts.orderBy('person_id','obs_end'))

# Get the max of those columns per sample to indicate if they had that LOINC Group in the obs window. 
meas_data_max = meas_data.groupBy(['person_id', 'obs_end']).max()
meas_data_max = meas_data_max.drop('max(person_id)')
# Rename columns without max( )
for name in meas_data_max.schema.names:
  meas_data_max = meas_data_max.withColumnRenamed(name, name.replace('max(', ''))
for name in meas_data_max.schema.names:
  meas_data_max = meas_data_max.withColumnRenamed(name, name.replace(')', ''))
display(meas_data_max.orderBy('person_id','obs_end'))
  
# Combine the max and the count data together. 
meas_data = meas_data_max.join(meas_data_counts, on = ['person_id', 'obs_end'], how = 'inner')
display(meas_data.orderBy('person_id','obs_end'))

# display(meas_data)
# # Fill in patients without any measurement info with 0 for all LOINC Group columns.
labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
meas_data = meas_data.join(labels, on = ['person_id', 'obs_end'], how = 'right')
meas_data = meas_data.fillna(0)

# get number of samples
print("# of samples: " + str( meas_data.count() ) )

# Save off the data. 
meas_data.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.loinc_feat')
display(meas_data.orderBy('person_id','obs_end'))


# COMMAND ----------

# Get proportions of patients with these measurements. 
means = meas_data.drop('person_id', 'obs_end')
means = means.agg(*(avg(c).alias(c) for c in means.columns))
display(means)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- -- DROP TABLE pos_out_cov_test_pred_cov_inpat.loinc_feat;
# MAGIC -- DROP TABLE identify_long_cov.loinc_feat;
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.loinc_feat;

# COMMAND ----------

