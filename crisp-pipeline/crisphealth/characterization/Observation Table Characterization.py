# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the observation Table, including the number of patients, and observation type breakdowns.  
# MAGIC
# MAGIC Observations seems to include history and current conditions, as well as some socioeconomic info.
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

obs = spark.table('crisp_sep2021.observation').select( 'person_id', 'observation_concept_id','observation_type_concept_id', 
                                                       'qualifier_concept_id', 'unit_concept_id', 'observation_source_value', 
                                                       'observation_source_concept_id', 'unit_source_value', 'qualifier_source_value', 
                                                      'observation_concept_name')
display(obs)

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

# Get number of unique patients that are in the table and how many observations they had. 
persons_w_obs = obs.groupBy('person_id').count().orderBy('count')
print('unique patients: ' + str(persons_w_obs.count()))
# 1,551,217 patients (35.7% of CRISP patients) had a observation documented.
# Median [IQR] observations per person: 4.0[2.0, 10.0]
# Total # of observations: 15,637,709

pd_obs_count = persons_w_obs.select('count').toPandas()['count']
make_hists(pd_obs_count, 'observations Per Person that had any', 'Total People in Hist', '# of observations', '# of People')
# Looking at zoomed in section of histogram. 
obs_num_cutoff = 20
make_hists(pd_obs_count[pd_obs_count <= obs_num_cutoff], 'observations Per Person that had any (<=' + str(obs_num_cutoff) + ' observations only)', 'Total Patients in Hist', '# of observations', '# of People')
print('Median [IQR] observations per person: ' + str(pd_obs_count.median()) + '[' + str(pd_obs_count.quantile(0.25)) + ', ' + str(pd_obs_count.quantile(0.75)) + ']')

total_obs = int(pd_obs_count.sum())
print('Total # of observations: ' + str(total_obs))


# COMMAND ----------

# Unique types of observations, and how many there are of each documented. 

def get_counts_w_concept_name(df, concepts, col_name, total):
  df = df.groupBy(col_name).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.join(concepts.withColumnRenamed('concept_id', col_name), on=col_name, how='inner')
  df = df.sort(col('count').desc())
  df = df.withColumn('proportion', (col('count')/total))
  display(df)
  return df

obs_types_counts = get_counts_w_concept_name(obs, concepts, 'observation_concept_id', total_obs)
# observation_concept_id has vague info about history, conditions, SDOH, etc. 

# get_counts_w_concept_name(obs, concepts, 'observation_type_concept_id', total_obs)
# observation_type_concept_id is entirely 'EHR'

# get_counts_w_concept_name(obs, concepts, 'qualifier_concept_id', total_obs)
# qualifier_concept_id is entirely no matching concept data.

# get_counts_w_concept_name(obs, concepts, 'unit_concept_id', total_obs)
# unit_concept_id is entirely "no matching concept"

obs_source_counts = get_counts_w_concept_name(obs, concepts, 'observation_source_concept_id', total_obs)
# observation_source_concept_id is similar to observation_concept_id, with a little more detail. will use this. 
obs_source_counts = obs_source_counts.withColumnRenamed('count', 'unique observations')
obs_source_counts = obs_source_counts.withColumnRenamed('proportion', 'proportion of unique observations') 


#Look at data that's in string form.

# obs_source_counts = val_counts_props(obs, 'observation_source_value')
# observation_source_value contains strings of concept names but more specific than observation_source_value, along with codes. 
# Has a lot more missing data though, compared to observation_source_concept_id being joined with concept names.

val_counts_props(obs, 'observation_source_value')
# observation_source_value is identical to mapping concept_name to observation_source_concept_id. Will use this. 

# val_counts_props(obs, 'unit_source_value')
# unit_source_value is entirely null.

# val_counts_props(obs, 'qualifier_source_value')
# qualifier_source_value is entirely null.

# val_counts_props(obs, 'observation_concept_name')
# observation_concept_name

# How many different observations are there? 
# Unique observations: 858
# Unique observations (Source): 3827
print('Unique observations: ' + str(obs_types_counts.count()))
print('Unique observations (Source): ' + str(obs_source_counts.count()))


# COMMAND ----------

# Find how many patients had each type of observation?
obs_pat_counts = obs.select('person_id', 'observation_source_concept_id').distinct().groupBy('observation_source_concept_id').count()
obs_pat_counts = obs_pat_counts.withColumnRenamed('count', 'unique patients with observation')
obs_pat_counts = obs_pat_counts.join(concepts.withColumnRenamed('concept_id', 'observation_source_concept_id'), on='observation_source_concept_id', how='inner')
obs_pat_counts = obs_pat_counts.sort(col('unique patients with observation').desc())
obs_pat_counts = obs_pat_counts.withColumn('proportion of all CRISP patients', col('unique patients with observation')/4349184)

display(obs_pat_counts)



# COMMAND ----------


# Combine with unique observation data into one table
both = obs_pat_counts.join(obs_source_counts, on=['observation_source_concept_id', 'concept_name'], how='outer')
both = both.select('observation_source_concept_id', 'concept_name', 'unique observations', 
                   'proportion of unique observations', 'unique patients with observation', 
                   'proportion of all CRISP patients')
both = both.sort(col('unique patients with observation').desc())
display(both)

# COMMAND ----------

# Find out what vocabularies the data is in. 

# 100% of observation data is also originally in ICD10CM. May need to combine with condition table for featurization of conditions, elixhauser/charlson, and histories. 

cond = spark.table('crisp_sep2021.observation').select('person_id', 'observation_source_concept_id')
# Load in relevant concept_ids.
concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')
merged = cond.join(concepts.withColumnRenamed('concept_id', 'observation_source_concept_id'), on='observation_source_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')



# COMMAND ----------

# Find out what vocabularies the data is in. 

# 100% of observation data is also originally in ICD10CM. May need to combine with condition table for featurization of conditions, elixhauser/charlson, and histories. 

cond = spark.table('crisp_sep2021.observation').select('person_id', 'observation_concept_id')
# Load in relevant concept_ids.
concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')
merged = cond.join(concepts.withColumnRenamed('concept_id', 'observation_concept_id'), on='observation_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')



# COMMAND ----------

