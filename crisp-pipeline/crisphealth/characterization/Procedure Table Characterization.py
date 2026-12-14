# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Procedure_Occurrence Table, including the number of patients, and procedure frequency breakdowns.  
# MAGIC  
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 18 Mar 2022
# MAGIC
# MAGIC Runtime: a few min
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

proc = spark.table('crisp_sep2021.procedure_occurrence').select( 'person_id', 'procedure_concept_id', 'procedure_type_concept_id', 'modifier_concept_id', 
                                                                 'procedure_source_value', 'procedure_source_concept_id', 'modifier_source_value', 'quantity')

display(proc)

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


# COMMAND ----------

# Get number of unique patients that are in the table and how many procedures they had. 
persons_w_proc = proc.groupBy('person_id').count().orderBy('count')
print('unique patients: ' + str(persons_w_proc.count()))
# 486,041 patients (11.2% of CRISP patients) had a procedure documented.


# What's the distribution of quantity in rows of data?
# Per data dictionary, nans are quantity of 1.
quant_count = proc.select('quantity').toPandas().fillna(1)['quantity']
make_hists(quant_count, 'Quantity per Procedure Row', 'Total Procedures in Hist', 'Quantity of Procedure in Row', '# of Procedures')
print('min/max quantity per proc: ' + str(quant_count.min()) + ',' + str(quant_count.max()))
# ALL PROCEDURES HAVE QUANTITY OF ONE.

pd_proc_count = persons_w_proc.select('count').toPandas()['count']
make_hists(pd_proc_count, 'Procedures Per Person that had any', 'Total People in Hist', '# of Procedure Rows', '# of People')
# Looking at zoomed in section of histogram. 
proc_num_cutoff = 10
make_hists(pd_proc_count[pd_proc_count <= proc_num_cutoff], 'Procedures Per Person that had any (<=' + str(proc_num_cutoff) + ' encs only)', 'Total Patients in Hist', '# of Encounters', '# of People')
print('median [IQR] procedures per person: ' + str(pd_proc_count.median()) + '[' + str(pd_proc_count.quantile(0.25)) + ', ' + str(pd_proc_count.quantile(0.75)) + ']')
print('Total # of Procedures: ' + str(pd_proc_count.sum()))


# COMMAND ----------

# Unique types of procedures, and how many there are of each documented. 

def get_counts_w_concept_name(df, concepts, col_name):
  df = df.groupBy(col_name).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.join(concepts.withColumnRenamed('concept_id', col_name), on=col_name, how='inner')
  df = df.sort(col('count').desc())
  df = df.withColumn('proportion', col('count')/1992331)
  display(df)
  return df

proc_types_counts = get_counts_w_concept_name(proc, concepts, 'procedure_concept_id')
proc_types_counts = proc_types_counts.withColumnRenamed('count', 'unique procedures')
proc_types_counts = proc_types_counts.withColumnRenamed('proportion', 'proportion of unique procedures') 

# get_counts_w_concept_name(proc, concepts, 'procedure_source_concept_id')
# procedure_concept_id Seems identical to procedure_source_concept_id.

# get_counts_w_concept_name(proc, concepts, 'procedure_type_concept_id')
# procedure_type_concept_id just indicates where data came from, all of which is "EHR". Not useful.

# get_counts_w_concept_name(proc, concepts, 'modifier_concept_id')
# modifier_concept_id is completely null values.

# How many different procedure types are there? 
# Answer: 19,902
print('Unique Procedure Types: ' + str(proc_types_counts.count()))

#Look at data that's in string form.

# val_counts_props(proc, 'procedure_source_value')
# ALL of procedure_source_value is raw alphanumeric codes of some sort. Unclear what kind. 
# val_counts_props(proc, 'modifier_source_value')
# ALL OF modifier_source_value is NULL.

# COMMAND ----------

# Find how many patients had each type of procedure?
proc_pat_counts = proc.select('person_id', 'procedure_concept_id').distinct().groupBy('procedure_concept_id').count()
proc_pat_counts = proc_pat_counts.withColumnRenamed('count', 'unique patients with procedure')
proc_pat_counts = proc_pat_counts.join(concepts.withColumnRenamed('concept_id', 'procedure_concept_id'), on='procedure_concept_id', how='inner')
proc_pat_counts = proc_pat_counts.sort(col('unique patients with procedure').desc())
proc_pat_counts = proc_pat_counts.withColumn('proportion of all CRISP patients', col('unique patients with procedure')/4349184)

display(proc_pat_counts)



# COMMAND ----------


# Combine with unique procedures data into one table
both = proc_pat_counts.join(proc_types_counts, on=['procedure_concept_id','concept_name'], how='outer')
both = both.select('procedure_concept_id', 'concept_name', 'unique procedures', 
                   'proportion of unique procedures', 'unique patients with procedure', 
                   'proportion of all CRISP patients')
both = both.sort(col('unique patients with procedure').desc())
display(both)

# COMMAND ----------

# What are the vocabularies being used?

# Look at procedure_concept_id vocabulary. Almost entirely in ICD10PCS, only 0.002 is in SNOMED.
proc = spark.table('crisp_sep2021.procedure_occurrence').select('person_id', 'procedure_concept_id')
# Load in relevant concept_ids.
concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')
merged = proc.join(concepts.withColumnRenamed('concept_id', 'procedure_concept_id'), on='procedure_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')

# Look at procedure_source_concept_id vocabulary. Almost entirely in ICD10PCS, only 0.002 is in ICD10CM.
proc = spark.table('crisp_sep2021.procedure_occurrence').select('person_id', 'procedure_source_concept_id')
merged = proc.join(concepts.withColumnRenamed('concept_id', 'procedure_source_concept_id'), on='procedure_source_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')


# COMMAND ----------

