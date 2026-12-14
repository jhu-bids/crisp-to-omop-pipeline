# Databricks notebook source


# COMMAND ----------

# MAGIC %md
# MAGIC This notebook is meant to characterize the care_site Table, including the number of patients at each, and care site breakdowns.  
# MAGIC
# MAGIC Per the OMOP Data Dictionary: The CARE_SITE table contains a list of uniquely identified institutional (physical or organizational) units where healthcare delivery is practiced (offices, wards, hospitals, clinics, etc.).
# MAGIC
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 25 Mar 2022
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

site = spark.table('crisp_sep2021.care_site').select( 'care_site_name','place_of_service_concept_id', 
                                                       'location_id', 'care_site_source_value', 'place_of_service_source_value')
display(site)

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

# Get number of care sites in the dataset. 564

total_site = site.count()
print('Total # of care sites: ' + str(total_site))


# COMMAND ----------

# Unique types of care sites, and how many there are of each documented. 

def get_counts_w_concept_name(df, concepts, col_name, total):
  df = df.groupBy(col_name).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.join(concepts.withColumnRenamed('concept_id', col_name), on=col_name, how='inner')
  df = df.sort(col('count').desc())
  df = df.withColumn('proportion', (col('count')/total))
  display(df)
  return df

# site_types_counts = 
# get_counts_w_concept_name(site, concepts, 'place_of_service_concept_id', total_site)
# place_of_service_concept_id is all NULL.

# get_counts_w_concept_name(site, concepts, 'location_id', total_site)
# location_id is also all NULL.

#Look at data that's in string form.

site_source_counts = val_counts_props(site, 'care_site_name')
# care_site_name is actual names of places of care, with some exceptions that appear to just be locations. 

val_counts_props(site, 'place_of_service_source_value')
# place_of_service_source_value indicates categories of types of care sites. 

# val_counts_props(site, 'care_site_source_value')
# care_site_source_value is a 6 digit number. Not sure what this is or what it's good for. 


# COMMAND ----------

