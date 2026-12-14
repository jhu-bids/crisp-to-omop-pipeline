# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Concept_relationship Table, with the main aim of creating a way to convert SNOMED codes to ICD codes.
# MAGIC Also creates dictionary for converting ICD10 PCS codes to CCS codes. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 30 Mar 2022
# MAGIC
# MAGIC Runtime:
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

# Unique types of each column, and how many there are of each documented. 

val_counts_props(rel, 'relationship_id')
# relationship_id has 496 different unique values. Some clearly only apply to certain types of concepts. 
# will need to look at these on a per vocabulary basis. 

# val_counts_props(rel, 'valid_start_date')
# valid_start_date is entirely NULL.

# val_counts_props(rel, 'valid_end_date')
# valid_end_date is entirely NULL.

# val_counts_props(rel, 'invalid_reason')
# invalid_reason is entirely NULL.



# COMMAND ----------

# Make dictionary of SNOMED to ICD10 codes.

# Get all SNOMED Concepts as a list.
snomed = conc.where(col('vocabulary_id') == 'SNOMED').select('concept_id')
# snomed = list(snomed.toPandas()['concept_id'])

# Get all ICD-CM concepts.
icd = conc.where(col('vocabulary_id') == 'ICD10CM').select('concept_id')
# icd = list(icd.toPandas()['concept_id'])

# Only keep rows of concept_relationships where concept 1 is SNOMED and concept 2 is ICD. 
snomed_to_icd = rel.join(snomed.withColumnRenamed('concept_id', 'concept_id_1'), on='concept_id_1', how='right')
snomed_to_icd = snomed_to_icd.join(icd.withColumnRenamed('concept_id', 'concept_id_2'), on='concept_id_2', how='right')

# JOIN IS MUCH FASTER THAN ISIN, don't use code below. Code below took >30 min to run.
# snomed_to_icd = rel.where(col('concept_id_1').isin(snomed))
# snomed_to_icd = snomed_to_icd.where((col('concept_id_2').isin(icd)))
# snomed_to_icd = rel.where(col('concept_id_1').isin(snomed)) & (col('concept_id_2').isin(icd))

val_counts_props(snomed_to_icd, 'relationship_id')
# Options for SNOMED to ICD relationship are 98% Mapped from, remaining 2% are null, or Value mapped from. 

# Will keep both mapping options as equivalence. 
snomed_to_icd = snomed_to_icd.where(col('relationship_id') != 'null')

# save off as table for converting SNOMED to ICD10CM.
snomed_to_icd.write.saveAsTable("SNOMED_to_ICD10CM")


# COMMAND ----------

val_counts_props(snomed_to_icd, 'relationship_id')

# COMMAND ----------



# COMMAND ----------

