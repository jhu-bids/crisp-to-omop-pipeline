# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Concept Table, with the main aim of determining what standard codes exist in here.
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
concepts = spark.table('omop_vocab_20210727.concept').select('*')


display(concepts)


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

val_counts_props(concepts, 'domain_id')
# domain_id tells you what kind of info it is, such as drug, location, condition, etc. To some degree used to tell which columns/tables the concept might be in. 

val_counts_props(concepts, 'vocabulary_id')
# vocabulary_id indicates the standard being used, if any, such as ICD10CM, RxNorm, LOINC.

val_counts_props(concepts, 'concept_class_id')
# concept_class_id also indicates the standard being used. Not sure difference between this and vocabulary_id.

val_counts_props(concepts, 'standard_concept')
# standard_concept either Null, S, or C. Not sure what these mean. 
# Per data dictionary : ‘S’ (Standard Concept) and ‘C’ (Classification Concept)

val_counts_props(concepts, 'concept_code')
# concept_code looks like the raw actual code from the relevant vocabulary/concept_class.

val_counts_props(concepts, 'valid_start_date')
# valid_start_date is entirely NULL.

val_counts_props(concepts, 'valid_end_date')
# valid_end_date is entirely NULL.

val_counts_props(concepts, 'invalid_reason')
# invalid_reason is either Null, D, or U.  
# Per data dictionary: Possible values are D (deleted), U (replaced with an update) or NULL when valid_end_date has the default value.

