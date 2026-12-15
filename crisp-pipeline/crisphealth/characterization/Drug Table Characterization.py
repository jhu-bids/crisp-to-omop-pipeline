# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Drug_Exposure Table, including the number of patients, and drug frequency breakdowns.  
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 22 Mar 2022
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

# med = spark.table('crisp_sep2021.drug_exposure')
med = spark.table('crisp_jan2022.drug_exposure')

med = med.select( 'person_id', 'drug_concept_id', 'drug_type_concept_id', 'quantity', 'days_supply', 
                                                         'route_concept_id', 'drug_source_value', 'drug_source_concept_id', 
                                                         'route_source_value', 'dose_unit_source_value', 'target_concept_name')
display(med)

# Load in relevant concept_ids and tack them on to be human readable. 
concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')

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

# Get number of unique patients that are in the table and how many medication orders they had. 
persons_w_med = med.groupBy('person_id').count().orderBy('count')
print('unique patients: ' + str(persons_w_med.count()))
# 2,251,336 patients (51.8% of CRISP patients) had a medication documented.

# What's the distribution of quantity in rows of data?
# Per data dictionary, nans are quantity of 1.
quant_count = med.select('quantity').toPandas().fillna(1)['quantity']
make_hists(quant_count, 'Quantity per Drug Row', 'Total Drug in Hist', 'Quantity of Drug in Row', '# of Drug')
print('min/max quantity per med: ' + str(quant_count.min()) + ',' + str(quant_count.max()))
# ALL Drugs HAVE QUANTITY OF ONE.

pd_med_count = persons_w_med.select('count').toPandas()['count']
make_hists(pd_med_count, 'Drugs Per Person that had any', 'Total People in Hist', '# of Drug Rows', '# of People')
# Looking at zoomed in section of histogram. 
med_num_cutoff = 10
make_hists(pd_med_count[pd_med_count <= med_num_cutoff], 'Drugs Per Person that had any (<=' + str(med_num_cutoff) + ' Drugs only)', 'Total Patients in Hist', '# of Drugs', '# of People')
print('median [IQR] Drugs per person: ' + str(pd_med_count.median()) + '[' + str(pd_med_count.quantile(0.25)) + ', ' + str(pd_med_count.quantile(0.75)) + ']')
print('Total # of Drugs: ' + str(pd_med_count.sum()))


# COMMAND ----------

# Unique types of drug exposures, and how many there are of each documented. 

def get_counts_w_concept_name(df, concepts, col_name):
  df = df.groupBy(col_name).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.join(concepts.withColumnRenamed('concept_id', col_name), on=col_name, how='inner')
  df = df.sort(col('count').desc())
  df = df.withColumn('proportion', col('count')/4246504)
  display(df)
  return df

med = med.join(concepts.withColumnRenamed('concept_id', 'drug_concept_id'), on = 'drug_concept_id', how = 'left')

get_counts_w_concept_name(med, concepts, 'drug_concept_id')


# get_counts_w_concept_name(med, concepts, 'drug_type_concept_id')
# drug_type concept is just all "EHR"

# get_counts_w_concept_name(med, concepts, 'route_concept_id')
# route_concept_id is 99.7% intramuscular, indicating to me this is almost entirely vaccination data and probably nothing else. this is weird. 

# get_counts_w_concept_name(med, concepts, 'drug_source_concept_id')
# drug_source_concept_id looks identical to drug_concept_id.



#Look at data that's in string form.

# val_counts_props(med, 'drug_source_value')
# ALL of drug_source_value is raw alphanumeric codes of some sort with descriptions. drug_concept_id would likely work better.

# val_counts_props(med, 'route_source_value')
# ALL OF route_source_value is NULL.

# val_counts_props(med, 'dose_unit_source_value')
# ALL OF dose_unit_source_value is NULL.

med_types_counts = val_counts_props(med, ['target_concept_name', 'concept_code'])
med_types_counts = med_types_counts.withColumnRenamed('count', 'unique drug_orders')
med_types_counts = med_types_counts.withColumnRenamed('proportion', 'proportion of unique drug orders') 
# target_concept_name looks like cleaned versions of drug_concept_id concepts names.

# Vocabulary of drug data. Almost entirely in RXNorm.
val_counts_props(med, 'vocabulary_id')

# How many different drugs are there? 
# Answer: 30 unique types of drugs, most of them being vaccinations. This is odd, where are the actual meds? 
print('Unique drug Types: ' + str(med_types_counts.count()))

# COMMAND ----------

# Find how many patients had each type of drug?
med_pat_counts = med.select('person_id', 'target_concept_name').distinct().groupBy('target_concept_name').count()
med_pat_counts = med_pat_counts.withColumnRenamed('count', 'unique patients with drug')
# med_pat_counts = med_pat_counts.join(concepts.withColumnRenamed('concept_id', 'drug_concept_id'), on='drug_concept_id', how='inner')
med_pat_counts = med_pat_counts.sort(col('unique patients with drug').desc())
med_pat_counts = med_pat_counts.withColumn('proportion of all CRISP patients', col('unique patients with drug')/4349184)

display(med_pat_counts)



# COMMAND ----------


# Combine with unique medication data into one table
both = med_pat_counts.join(med_types_counts, on='target_concept_name', how='outer')
both = both.select('target_concept_name', 'unique drug_orders', 
                   'proportion of unique drug orders', 'unique patients with drug', 
                   'proportion of all CRISP patients')
both = both.sort(col('unique patients with drug').desc())
display(both)

# COMMAND ----------

# Time distribution of our vaccines?
times = spark.table('crisp_sep2021.drug_exposure').select('drug_exposure_start_date')
times = times.withColumn('obs_month', month( col('drug_exposure_start_date') ) )
times = times.withColumn('obs_year', year( col('drug_exposure_start_date') ) ) 
times = times.where( ( (col('obs_year') == 2020) & (col('obs_month') >= 10) ) | 
                     (col('obs_year') == 2021) )
times = times.groupby(['obs_month', 'obs_year']).count().orderBy('obs_year', 'obs_month')
display(times)

# COMMAND ----------

