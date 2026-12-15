# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Concept_relationship Table, with the main aim of creating a way to convert CPT or HCPC to ICD10PCS codes.
# MAGIC
# MAGIC Has to go to SNOMED as an in between, since that's what concept relationship is built off of.
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 4 August 2022
# MAGIC
# MAGIC Runtime: 1 min
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import os
import matplotlib.pyplot as plt
from pyspark.sql.functions import *

# COMMAND ----------

# Data imports. 

# Load in relevant concept info. 
conc = spark.table('omop_vocab_20210727.concept').select('concept_id', 'vocabulary_id', 'concept_code')
rel = spark.table('omop_vocab_20210727.concept_relationship').select('concept_id_1', 'concept_id_2', 'relationship_id')

display(conc)
display(rel)


# COMMAND ----------

# Histogram function
def make_hists(series_data, title, data_points_unit, xlabel, ylabel, bins=None):

    # Hist with raw counts.
    plt.figure()
    data_len = len(series_data.dropna())
    plt.title(title + '. ' + data_points_unit + ': ' + str(data_len))
    plt.xlabel(xlabel)
    plt.ylabel(ylabel)
    if bins != None:
      plt.bins(bins)
    series_data.hist()
    
    # Hist with proportions.
    plt.figure()
    plt.title(title + ', ' + data_points_unit + ': ' + str(data_len))
    plt.xlabel(xlabel)
    plt.ylabel('Proportion in Bin')
    if bins != None:
      plt.bins(bins)
    series_data.hist(density = False, weights = np.ones(data_len) / data_len)

# # Value counts and proportions function for pandas DFs.
# def val_counts_props(series_data):
#   counts = series_data.value_counts(dropna=False).rename('Counts')
#   prop = (counts/counts.sum()).rename('Proportion')
#   df_counts = pd.DataFrame(data = [counts, prop]).transpose()
#   return df_counts

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

# COMMAND ----------

# Make dictionary of CPT or HCPCS  to ICD10 codes.

# Get all CPT4 Concepts.
cpt = conc.where(col('vocabulary_id') == 'CPT4').select('concept_id', 'concept_code')
cpt = cpt.withColumnRenamed('concept_code', 'cpt_code')
# display(cpt)

# Get all HCPCS concepts. 
hcpcs = conc.where(col('vocabulary_id') == 'HCPCS').select('concept_id', 'concept_code')
hcpcs = hcpcs.withColumnRenamed('concept_code', 'hcpcs_code')

# display(hcpcs)

# Get all ICD-PCS concepts.
icd = conc.where(col('vocabulary_id') == 'ICD10PCS').select('concept_id', 'concept_code')
icd = icd.withColumnRenamed('concept_code', 'icd_code')

# Get all SNOMED concepts.
snomed = conc.where(col('vocabulary_id') == 'SNOMED').select('concept_id', 'concept_code')
snomed = snomed.withColumnRenamed('concept_code', 'snomed_code')

# Only keep rows of concept_relationships where concept 1 is CPT and concept 2 is SNOMED. 
cpt_to_snomed = rel.join(cpt.withColumnRenamed('concept_id', 'concept_id_1'), on='concept_id_1', how='inner')
cpt_to_snomed = cpt_to_snomed.join(snomed.withColumnRenamed('concept_id', 'concept_id_2'), on='concept_id_2', how='inner')
cpt_to_snomed = cpt_to_snomed.withColumnRenamed('concept_id_1', 'concept_id_cpt')
cpt_to_snomed = cpt_to_snomed.withColumnRenamed('concept_id_2', 'concept_id_snomed')
cpt_to_snomed = cpt_to_snomed.withColumnRenamed('relationship_id', 'relationship_id_cpt_to_snomed')
# display(cpt_to_snomed)
# Find rows of concept relationships where concept 1 is SNOMED and concept 2 is ICD10PCS.
snomed_to_icdpcs = rel.join(snomed.withColumnRenamed('concept_id', 'concept_id_1'), on='concept_id_1', how='inner')
snomed_to_icdpcs = snomed_to_icdpcs.join(icd.withColumnRenamed('concept_id', 'concept_id_2'), on='concept_id_2', how='inner')
snomed_to_icdpcs = snomed_to_icdpcs.withColumnRenamed('relationship_id', 'relationship_id_snomed_to_icd')
snomed_to_icdpcs = snomed_to_icdpcs.withColumnRenamed('concept_id_1', 'concept_id_snomed')
snomed_to_icdpcs = snomed_to_icdpcs.withColumnRenamed('concept_id_2', 'concept_id_icdpcs')
# Put it together. 
cpt_to_icdpcs = cpt_to_snomed.join(snomed_to_icdpcs, on='concept_id_snomed', how='inner')


# Only keep rows of concept_relationships where concept 1 is HCPCS and concept 2 is SNOMED. 
hcpcs_to_snomed = rel.join(hcpcs.withColumnRenamed('concept_id', 'concept_id_1'), on='concept_id_1', how='inner')
hcpcs_to_snomed = hcpcs_to_snomed.join(snomed.withColumnRenamed('concept_id', 'concept_id_2'), on='concept_id_2', how='inner')
hcpcs_to_snomed = hcpcs_to_snomed.withColumnRenamed('concept_id_1', 'concept_id_hcpcs')
hcpcs_to_snomed = hcpcs_to_snomed.withColumnRenamed('concept_id_2', 'concept_id_snomed')
hcpcs_to_snomed = hcpcs_to_snomed.withColumnRenamed('relationship_id', 'relationship_id_hcpcs_to_snomed')
# Put it together with the SNOMED to ICDPCS info.
hcpcs_to_icdpcs = hcpcs_to_snomed.join(snomed_to_icdpcs, on='concept_id_snomed', how='inner')


# COMMAND ----------

# Look at all the relationship options. 
print('CPT to ICDPCS')
display(cpt_to_icdpcs)
val_counts_props(cpt_to_icdpcs, ['relationship_id_cpt_to_snomed', 'relationship_id_snomed_to_icd'])

print('HCPCS to ICDPCS')
display(hcpcs_to_icdpcs)
val_counts_props(hcpcs_to_icdpcs, ['relationship_id_hcpcs_to_snomed', 'relationship_id_snomed_to_icd'])


# COMMAND ----------

# Determine the relationships to keep for each converter. 

# Will keep all the relationship options, and there's no nulls.
# cpt_to_icdpcs = cpt_to_icdpcs.where(col('relationship_id') != 'null')

# hcpcs_to_icdpcs = hcpcs_to_icdpcs.where(col('relationship_id') != 'null')

# Keep the relevant columns and get only unique combinations. 
cpt_to_icdpcs = cpt_to_icdpcs.select('cpt_code', 'icd_code').distinct()
hcpcs_to_icdpcs = hcpcs_to_icdpcs.select('hcpcs_code', 'icd_code').distinct()


# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE default.CPT4_to_ICD10PCS;
# MAGIC DROP TABLE default.HCPCS_to_ICD10PCS;

# COMMAND ----------

# save off as table for converting CPT4 of HCPCS to ICD10PCS
cpt_to_icdpcs.write.saveAsTable("CPT4_to_ICD10PCS")
hcpcs_to_icdpcs.write.saveAsTable("HCPCS_to_ICD10PCS")

# COMMAND ----------

# Allow downloading of converter tables.
display(cpt_to_icdpcs)


# COMMAND ----------

display(hcpcs_to_icdpcs)

# COMMAND ----------

display()

# COMMAND ----------

