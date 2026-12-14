# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Visit_Occurrence Table, including the number of patients, and type of encounter breakdowns.  
# MAGIC
# MAGIC Hoping to get: patients with Covid, Urgent Care Visits, ED visits, hospital stays, ICU stays, ICU stays with MV, and mortality. 
# MAGIC
# MAGIC Did get: ED visits, outpatient visits, hospital stays, observation stays. No info in tihs table on covid, specifically urgent care, ICU stays, or mortality.
# MAGIC
# MAGIC Also looks at when the earliest/latest visits were from. 
# MAGIC
# MAGIC Also looks at proportion of patients with visits that had procedures/drugs exposures (vaccines)/conditions documented. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 17 Mar 2022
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

# visit = spark.table('crisp_sep2021.visit_occurrence').select('visit_occurrence_id', 'person_id', 'visit_concept_id', 
#                                                              'visit_type_concept_id', 'visit_source_concept_id', 'visit_source_value')
visit = spark.table('crisp_jan2022.visit_occurrence').select('visit_occurrence_id', 'person_id', 'visit_concept_id', 
                                                             'visit_type_concept_id', 'visit_source_concept_id', 'visit_source_value')

display(visit)

# Load in relevant concept_ids and tack them on to be human readable. 
concepts = spark.table('omop_vocab.concept').select('concept_id', 'concept_name')

# COMMAND ----------

# Histogram function
def make_hists(series_data, title, data_points_unit, xlabel, ylabel, bins=None):
    # Making sure you have data, title, xlabel, and ylabel inputs. 
# ADD IN THIS LATER.
    #     try:
#       series_data.
#     except:
#       print('Must input series_data as series.')
#     try:
#       print(title)
#     except: 
#       print('Must input title as string.')
#       print(xlabel)
#       print(ylabel)
    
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

# # Value counts and proportions function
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


# COMMAND ----------

# Get number of unique patients that are in the table and how many encounters they had. 
persons_w_enc = visit.groupBy('person_id').count().orderBy('count')
# print('unique patients: ' + str(persons_w_enc.count()))

#2022339 unique people in this table, roughly 46% of CRISP therefore having at least one encounter. 

pd_enc_count = persons_w_enc.select('count').toPandas()['count']
make_hists(pd_enc_count, 'Encounters Per Person that had any', 'Total People in Hist', '# of Encounters', '# of People')
# Looking at zoomed in section of histogram. 
enc_num_cutoff = 10
make_hists(pd_enc_count[pd_enc_count <= enc_num_cutoff], 'Encounters Per Person that had any (<=' + str(enc_num_cutoff) + ' encs only)', 'Total Patients in Hist', '# of Encounters', '# of People')
print('median [IQR] encounters per person: ' + str(pd_enc_count.median()) + '[' + str(pd_enc_count.quantile(0.25)) + ', ' + str(pd_enc_count.quantile(0.75)) + ']')
print('Total # of Encounters: ' + str(pd_enc_count.sum()))

# COMMAND ----------

# Unique types of visits, and how many there are of each. 

def get_counts_w_concept_name(df, concepts, col):
  df = visit.groupBy(col).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.withColumnRenamed(col, 'concept_id').join(concepts, on='concept_id', how='inner')
  display(df)

get_counts_w_concept_name(visit, concepts, 'visit_concept_id')

# It's not visit_type_concept_id, this just says all of the info was derived from EHR.
get_counts_w_concept_name(visit, concepts, 'visit_type_concept_id')

#visit_source_concept_id is the same as visit_concept_id.
get_counts_w_concept_name(visit, concepts, 'visit_source_concept_id')

#visit_source_value has more specific info in string form.
val_counts_props(visit, 'visit_source_value')
val_counts_props(visit, ['visit_source_value', 'visit_concept_id'])

# CHRONIC VISITS ARE OUTPATIENT. 

# COMMAND ----------

# Find how many patients had each type of visit, and how man of each visit patients had. 
visit_types = ['Chronic patient with ED', 'Chronic patient', 'Observation', 'Inpatient', 'Inpatient with ED', 'Outpatient with ED', 'Outpatient']
pat_nums = list()

for type in visit_types:
  temp = visit.where(col('visit_source_value') == type)
  if type == 'Chronic patient with ED':
    display(temp)
  pat_nums.append(temp.select('person_id').distinct().count())
  # Find how many types of each visit unique patients had.
  temp_count = temp.groupBy('person_id').count().orderBy('count')
  temp_count = temp_count.select('count').toPandas()['count']
  make_hists(temp_count,  type + ' Visits Per Person that had any', 'Total People in Hist', '# of ' + type + ' Visits', '# of People')
  make_hists(temp_count[temp_count <= 10], type + ' Visits Per Person that had at least 1, but less than 10', 'Total People in Hist', '# of ' + type + ' Visits', '# of People')
  

pats_with_visits = pd.DataFrame(data={'visit types':visit_types, '# patients with type':pat_nums})
pats_with_visits.loc[:, 'Proportion of CRISP people with type'] = pats_with_visits['# patients with type']/4349184
display(pats_with_visits.sort_values('Proportion of CRISP people with type', ascending=False))

# COMMAND ----------

# Find out what time period this data is from. 
# visit = spark.table('crisp_sep2021.visit_occurrence')
visit = spark.table('crisp_jan2022.visit_occurrence')

min_date = visit.select('visit_start_datetime').agg({'visit_start_datetime': 'min'}).show()
max_date = visit.select('visit_end_datetime').agg({'visit_end_datetime': 'max'}).show()

# COMMAND ----------

# looks at proportion of patients with visits that had procedures/drugs exposures (vaccines)/conditions documented.
persons_w_enc = visit.select('person_id').distinct()

for table in ['condition_occurrence', 'drug_exposure', 'procedure_occurrence', 'death', 'measurement', 'observation']:
  # Load in people that had conditions/drugs/procedures
  data = spark.table('crisp_sep2021.' + table).select('person_id').distinct()

  # Get # of people that had visit/condition/drug/proc
  visit_people = persons_w_enc.count()
  data_people = data.count()

  # Get # of people that had a visit, and a condition/drug/proc/etc..
  data = data.join(persons_w_enc, on='person_id', how='inner')
  
  data_visit_count = data.count()

  # Print off results. 
  print('Patients with at least 1 ' + table + ' and at least 1 visit: ' + str(data_visit_count))
  print('Proportion of Patients with at least 1 ' + table + ' that had at least 1 visit: ' + str(data_visit_count/data_people))
  print('Proportion of Patients with at least 1 visit that had at least 1 ' + table + ': ' + str(data_visit_count/visit_people))
  print('')

# COMMAND ----------

