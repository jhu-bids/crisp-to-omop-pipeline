# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the condition_occurrence Table, including the number of patients, and condition breakdowns.  
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 23 Mar 2022
# MAGIC
# MAGIC Runtime:
# MAGIC

# COMMAND ----------



# Package setup
import numpy as np
import pandas as pd
import os
# import icd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *

# COMMAND ----------

# Data imports. 

cond = spark.table('crisp_sep2021.condition_occurrence').select( 'person_id', 'condition_concept_id','condition_type_concept_id',
                                                               'condition_source_concept_id', 'condition_status_source_value', 
                                                               'condition_status_concept_id', 'condition_concept_name',
                                                               'condition_start_date', 'condition_end_date')
display(cond)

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

# Get number of unique patients that are in the table and how many conditions they had. 
persons_w_cond = cond.groupBy('person_id').count().orderBy('count')
print('unique patients: ' + str(persons_w_cond.count()))
# 1,964,441 patients (45.2% of CRISP patients) had a condition documented.

pd_cond_count = persons_w_cond.select('count').toPandas()['count']
make_hists(pd_cond_count, 'Conditions Per Person that had any', 'Total People in Hist', '# of Conditions', '# of People')
# Looking at zoomed in section of histogram. 
cond_num_cutoff = 50
make_hists(pd_cond_count[pd_cond_count <= cond_num_cutoff], 'Conditions Per Person that had any (<=' + str(cond_num_cutoff) + ' Conditions only)', 'Total Patients in Hist', '# of Conditions', '# of People')
print('Median [IQR] Conditions per person: ' + str(pd_cond_count.median()) + '[' + str(pd_cond_count.quantile(0.25)) + ', ' + str(pd_cond_count.quantile(0.75)) + ']')

total_cond = int(pd_cond_count.sum())
print('Total # of Conditions: ' + str(total_cond))


# COMMAND ----------

# Unique types of Condition exposures, and how many there are of each documented. 

def get_counts_w_concept_name(df, concepts, col_name, total):
  df = df.groupBy(col_name).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.join(concepts.withColumnRenamed('concept_id', col_name), on=col_name, how='inner')
  df = df.sort(col('count').desc())
  df = df.withColumn('proportion', (col('count')/total))
  display(df)
  return df

get_counts_w_concept_name(cond, concepts, 'condition_concept_id', total_cond)

# get_counts_w_concept_name(cond, concepts, 'condition_type_concept_id', total_cond)
# Condition_type_concept_id concept is just all "EHR"

cond_source_counts = get_counts_w_concept_name(cond, concepts, 'condition_source_concept_id', total_cond)
# condition_source_concept_id is similar to condition_concept_id, with a little more detail. 
cond_source_counts = cond_source_counts.withColumnRenamed('count', 'unique Condition_orders')
cond_source_counts = cond_source_counts.withColumnRenamed('proportion', 'proportion of unique Condition orders') 

# get_counts_w_concept_name(cond, concepts, 'condition_status_concept_id', total_cond)
# condition_status_concept_id is all NULL. 

#Look at data that's in string form.

# val_counts_props(cond, 'condition_status_source_value')
# ALL of Condition_source_value is all NULL.

# condition_concept_name is identical to condition_concept_id but already with name. 
cond_types_counts = val_counts_props(cond, 'condition_concept_name')


# How many different Conditions are there? 
# Answer: 11416 unique types of Conditions
print('Unique Conditions: ' + str(cond_types_counts.count()))
print('Unique Conditions (Source): ' + str(cond_source_counts.count()))

# COMMAND ----------

# Find how many patients had each type of Condition?
cond_pat_counts = cond.select('person_id', 'condition_source_concept_id').distinct().groupBy('condition_source_concept_id').count()
cond_pat_counts = cond_pat_counts.withColumnRenamed('count', 'unique patients with Condition')
cond_pat_counts = cond_pat_counts.join(concepts.withColumnRenamed('concept_id', 'condition_source_concept_id'), on='condition_source_concept_id', how='inner')
cond_pat_counts = cond_pat_counts.sort(col('unique patients with Condition').desc())
cond_pat_counts = cond_pat_counts.withColumn('proportion of all CRISP patients', col('unique patients with Condition')/4349184)

display(cond_pat_counts)



# COMMAND ----------


# Combine with unique condition data into one table
both = cond_pat_counts.join(cond_source_counts, on=['condition_source_concept_id', 'concept_name'], how='outer')
both = both.select('condition_source_concept_id', 'concept_name', 'unique Condition_orders', 
                   'proportion of unique Condition orders', 'unique patients with Condition', 
                   'proportion of all CRISP patients')
both = both.sort(col('unique patients with Condition').desc())
display(both)

# COMMAND ----------

# Conditions by type of visit? 
cond_w_visit = spark.table('crisp_sep2021.condition_occurrence').select('person_id', 'condition_source_concept_id', 'visit_occurrence_id')
visit = spark.table('crisp_sep2021.visit_occurrence').select('visit_occurrence_id', 'visit_source_value')
cond_w_visit = cond_w_visit.join(visit, on='visit_occurrence_id', how='left' )
cond_w_visit = cond_w_visit.join(concepts.withColumnRenamed('concept_id', 'condition_source_concept_id'), on='condition_source_concept_id', how='left')
val_counts_props(cond_w_visit, 'visit_source_value')

# Elixhauser/Charlson by type of visit?

# Most common conditions by type of visit?
visit_types = ['Outpatient', 'Outpatient with ED', 'Inpatient with ED', 'Inpatient', 'Observation']
for type in visit_types:
  print(type)
  temp = cond_w_visit.where(col('visit_source_value') == type)
  val_counts_props(temp, 'concept_name')


# COMMAND ----------

# Do all conditions have start/end dates? Yes, they are all filled out. 
val_counts_props(cond, 'condition_start_date')
val_counts_props(cond, 'condition_end_date')

print('Start Nulls: ')
print( cond.where(col('condition_start_date').isNull()).count() )
print('End Nulls: ')
print ( cond.where(col('condition_start_date').isNull()).count() )

# COMMAND ----------

# What are the vocabularies being used?

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)

cond = spark.table('crisp_sep2021.condition_occurrence').select('person_id', 'condition_concept_id')
# Load in relevant concept_ids.
concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')
merged = cond.join(concepts.withColumnRenamed('concept_id', 'condition_concept_id'), on='condition_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')

# Basically all condition_concept_id data is in SNOMED. Will have to convert all to ICD?
cond = spark.table('crisp_sep2021.condition_occurrence').select('person_id', 'condition_source_concept_id')
merged = cond.join(concepts.withColumnRenamed('concept_id', 'condition_source_concept_id'), on='condition_source_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')

# All of the condition_source_concept_id is in ICD10CM already. 

# COMMAND ----------

