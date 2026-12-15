# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the procedure_occurrence Table.
# MAGIC
# MAGIC It uses the CCS framework developed by AHRQ to generate features. 
# MAGIC
# MAGIC To run for different label spaces, replace all the current schema being run with the new one in the third cell.
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 20 Apr 2022
# MAGIC
# MAGIC Runtime: 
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
proc = spark.table(data_schema_name + '.procedure_occurrence').select('person_id', 'procedure_concept_id', 'procedure_date')

# Load in relevant concept_ids and concept_codes.
concepts = spark.table(omop_schema_name + '.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')

# Attach vocabulary info.
proc = proc.join(concepts.withColumnRenamed('concept_id', 'procedure_concept_id'), on = 'procedure_concept_id', how = 'left')

display(proc)

# COMMAND ----------

# Just get the relevant procedure data to your labels. 
# implement Point in interval range join for efficiency?

labels = spark.table(schema_name + '.labels').select('person_id', 'obs_start', 'obs_end')
proc_data = proc.join(labels, on = 'person_id', how = 'right')
# display(drug_data)
proc_data = proc_data.where( ( col('procedure_date') >= col('obs_start') ) & ( col('procedure_date') <= col('obs_end') ) )

# Use the conversion table from ICD10PCS to CCS developed by AHRQ
# https://www.hcup-us.ahrq.gov/toolssoftware/ccs10/ccs10.jsp 

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

# Create dataframe to join with for conversion.
icd_to_ccs = spark.table('icd10pcs_to_ccs').select('ICD-10-PCS_CODE', 'ICD-10-PCS_CODE_DESCRIPTION', 'CCS_CATEGORY', 'CCS_CATEGORY_DESCRIPTION', 'MULTI_CCS_LVL_1', 'MULTI_CCS_LVL_1_LABEL')

# Join with procedure data.
proc_data = proc_data.join(icd_to_ccs.withColumnRenamed('ICD-10-PCS_CODE', 'concept_code'), on = 'concept_code', how = 'left')
display(proc_data)

# Get unique CCS categories as iterable. 
unique_ccs = val_counts_props(icd_to_ccs, ['CCS_CATEGORY', 'CCS_CATEGORY_DESCRIPTION']).orderBy('CCS_CATEGORY').toPandas()['CCS_CATEGORY']
# print(unique_ccs)

# Get unique CCS LVL 1 Labels as iterable. 
unique_ccs_lvl1 = val_counts_props(icd_to_ccs, ['MULTI_CCS_LVL_1', 'MULTI_CCS_LVL_1_LABEL']).orderBy('MULTI_CCS_LVL_1').toPandas()['MULTI_CCS_LVL_1']
# print(unique_ccs)

# Make a column for each CCS category that indicates if that row was that CCS code. 
for ccs_code in unique_ccs:
  proc_data = proc_data.withColumn('ccs_' + str(ccs_code) + '_flag', (col('CCS_CATEGORY') == ccs_code).cast('integer') )

for ccs_lvl1 in unique_ccs_lvl1:
  proc_data = proc_data.withColumn('ccs_multi_lvl1_' + str(ccs_lvl1) + '_flag', (col('MULTI_CCS_LVL_1') == ccs_lvl1).cast('integer') )
display(proc_data)

# Get the max of those columns per patient to indicate if they had that CCS code in the obs window. 
proc_data = proc_data.drop('concept_code', 'procedure_concept_id', 'procedure_date', 'procedure_concept_id', 'concept_name', 'vocabulary_id', 'obs_start', 
                          'ICD-10-PCS_CODE_DESCRIPTION', 'CCS_CATEGORY', 'CCS_CATEGORY_DESCRIPTION', 'MULTI_CCS_LVL_1')
proc_data = proc_data.groupBy(['person_id', 'obs_end']).max()
proc_data = proc_data.drop('max(person_id)')

# Rename columns without max( )
for name in proc_data.schema.names:
  proc_data = proc_data.withColumnRenamed(name, name.replace('max(', ''))
for name in proc_data.schema.names:
  proc_data = proc_data.withColumnRenamed(name, name.replace(')', ''))

# display(proc_data)
# # Fill in patients without any procedure info with 0 for all CCS code columns.
labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
proc_data = proc_data.join(labels, on = ['person_id', 'obs_end'], how = 'right')
proc_data = proc_data.fillna(0)
proc_data = proc_data.orderBy('person_id')

# get number of samples
print("# of samples: " + str( proc_data.count() ) )

# Save off the data. 
proc_data = proc_data.withColumn('person_id', col('person_id').cast('integer'))
proc_data.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + ".proc_feat")
display(proc_data)


# COMMAND ----------

# Get proportions of patients with these procedures. 
means = proc_data.drop('person_id', 'obs_end')
means = means.agg(*(avg(c).alias(c) for c in means.columns))
display(means)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- -- DROP TABLE IF EXISTS pos_out_cov_test_pred_cov_inpat.proc_feat
# MAGIC -- DROP TABLE identify_long_cov.proc_feat;
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.proc_feat;

# COMMAND ----------

