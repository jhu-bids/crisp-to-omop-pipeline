# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Death Table, including the number of patients that died, and whether these are only COVID deaths or general deaths.
# MAGIC
# MAGIC Per the OMOP Data Dictionary: The death domain contains the clinical event for how and when a Person dies. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 26 Mar 2022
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

death = spark.table('crisp_sep2021.death').select( 'person_id', 'death_type_concept_id', 
                                                       'cause_concept_id', 'cause_source_value', 'cause_source_concept_id', 'cause_source_value_concept_id')
display(death)

# Load in relevant concept_ids and tack them on to be human readable. 
concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name')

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

# Get number of deaths in the dataset.

# Get number of unique patients that are in the table and how many death they had. 
persons_w_death = death.groupBy('person_id').count().orderBy('count')
total_death = persons_w_death.count()
print('unique patients: ' + str(total_death))
# 57,518 (1.3% of CRISP patients) had a death documented.




# COMMAND ----------

# Unique types of deaths, and how many there are of each documented. 

def get_counts_w_concept_name(df, concepts, col_name, total):
  df = df.groupBy(col_name).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.join(concepts.withColumnRenamed('concept_id', col_name), on=col_name, how='inner')
  df = df.sort(col('count').desc())
  df = df.withColumn('proportion', (col('count')/total))
  display(df)
  return df

# ALL CAUSE OF DEATH INFORMATION IS NULL.

# death_types_counts = 
get_counts_w_concept_name(death, concepts, 'death_type_concept_id', total_death)
# death_type_concept_id

get_counts_w_concept_name(death, concepts, 'cause_concept_id', total_death)
# cause_concept_id

get_counts_w_concept_name(death, concepts, 'cause_source_concept_id', total_death)
# cause_source_concept_id 

get_counts_w_concept_name(death, concepts, 'cause_source_value_concept_id', total_death)
# cause_source_value_concept_id 

#Look at data that's in string form.

death_source_counts = val_counts_props(death, 'cause_source_value')
# cause_source_value 


# COMMAND ----------

# Find out when deaths took place.
min_date = spark.table('crisp_sep2021.death').select('death_date').agg({'visit_start_datetime': 'min'}).show()
max_date = spark.table('crisp_sep2021.death').select('death_date').agg({'visit_end_datetime': 'max'}).show()