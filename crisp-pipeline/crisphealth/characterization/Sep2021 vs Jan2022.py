# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the distribution of visits/procedures/drugs exposures (vaccines)/conditions/deaths/measurements/observations documented by year (2018, 2019, 2020, 2021). 
# MAGIC
# MAGIC Also investigates if the sep 2021 projection and jan 2022 projection are interoperable, and tables can be mixed/matched to make up for problems with data extractions. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 28 Mar 2022
# MAGIC
# MAGIC Runtime: 5 min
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

pers_sep = spark.table('crisp_sep2021.person').select('person_id')
visit_sep = spark.table('crisp_sep2021.visit_occurrence').select('visit_start_date', 'person_id')
cond_sep = spark.table('crisp_sep2021.condition_occurrence').select('condition_start_date', 'person_id')
death_sep = spark.table('crisp_sep2021.death').select('death_date', 'person_id')
drug_sep = spark.table('crisp_sep2021.drug_exposure').select('drug_exposure_start_date', 'person_id')
proc_sep = spark.table('crisp_sep2021.procedure_occurrence').select('procedure_date', 'person_id')
obs_sep = spark.table('crisp_sep2021.observation').select('observation_date', 'person_id')
meas_sep = spark.table('crisp_sep2021.measurement').select('measurement_date', 'person_id')

pers_jan = spark.table('crisp_jan2022_update.person').select('person_id')
visit_jan = spark.table('crisp_jan2022_update.visit_occurrence').select('visit_start_date', 'person_id')
cond_jan = spark.table('crisp_jan2022_update.condition_occurrence').select('condition_start_date', 'person_id')
death_jan = spark.table('crisp_jan2022_update.death').select('death_date', 'person_id')
drug_jan = spark.table('crisp_jan2022_update.drug_exposure').select('drug_exposure_start_date', 'person_id')
proc_jan = spark.table('crisp_jan2022_update.procedure_occurrence').select('procedure_date', 'person_id')
obs_jan = spark.table('crisp_jan2022_update.observation').select('observation_date', 'person_id')
meas_jan = spark.table('crisp_jan2022_update.measurement').select('measurement_date', 'person_id')


# display(visit)

# Load in relevant concept_ids and tack them on to be human readable. 
# concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name')

# COMMAND ----------

# Get the breakdown of each data type by year, and how many unique patients per year per data type. 
tables_dict = {'sep': [visit_sep, cond_sep, death_sep, drug_sep, meas_sep, obs_sep, proc_sep],
               'jan': [visit_jan, cond_jan, death_jan, drug_jan, meas_jan, obs_jan, proc_jan]}

years = [2018, 2019, 2020, 2021]
# Dict to save off results to. 
results_dict = dict()

for key in tables_dict.keys():
  table_set = tables_dict[key]
  results = pd.DataFrame(index=years)
  
  for table in table_set:
    date_col = table.columns[0]
    data_name = date_col.split('_')[0]
    # Get year data from dates. 
    table = table.select(
      year(date_col).alias('year'),
      'person_id')
    # Filter to each year. 
    for year_filt in years:
      temp = table.where(table.year == year_filt)
      # Count up rows.
      results.loc[year_filt, 'unique ' + data_name] = temp.count()
      # Count up unique patients.
      results.loc[year_filt, 'unique patients w/ ' + data_name] = temp.groupby('person_id').count().count()

#   results = spark.createDataFrame(results.reset_index().rename(columns={'index':'year'}))
  results_dict[key] = results
  display( spark.createDataFrame(results.reset_index().rename(columns={'index':'year'}) ) )

# COMMAND ----------

# Examine the difference between the year break.
# NOT WORKING CORRECTLY RN.
diff = results_dict['jan'] - results_dict['sep']
display(diff)

# COMMAND ----------

# Analyze specific visit types per year. 
# visit = spark.table('crisp_sep2021.visit_occurrence').select('visit_start_date', 'person_id', 'visit_source_value')
visit = spark.table('crisp_jan2022_update.visit_occurrence').select('visit_start_date', 'person_id', 'visit_source_value')

# Get year data from dates. 
visit = visit.select(year('visit_start_date').alias('year'), 'person_id', 'visit_source_value')
types_by_year = visit.groupBy('year','visit_source_value').count()
for visit_type in ['Inpatient with ED', 'Inpatient', 'Outpatient', 'Outpatient with ED', 'Observation', 'Chronic patient', 'Chronic patient with ED']:
  display(types_by_year.where(types_by_year.visit_source_value == visit_type).orderBy('year'))


# COMMAND ----------


# How many patients had a visit at all each year? What proportion?
for filt_year in [2018, 2019, 2020, 2021]:
  # Get that year's data. 
  temp = visit.where( col('year') == filt_year)
  # Find people who had visits. 
  temp = temp.select('person_id').distinct().count()
  # Calculate proportion of and show that. 
  print('Patients in CRISP with visit in year ' + str(filt_year) + ': ' + str(temp/4349184))

# COMMAND ----------

# Are the Sep2021 and Jan2022 projections interoperable?
# Probably not, as it would appear unique IDs given to each row of each table are unique to each dataset unfortunately. 

# Are the tables 1:1?
# Function for joining the september/january version of the tables to establish interoperability by comparing # of rows when joined.
# table name is the name of the table excluding the schema as a string.
# join_cols is a list of columns tha will be selected from the tables and joined on for comparison. 
def join_compare(table_name, join_cols):
  print('Analyzing: ' + table_name + ', joined on ' + str(join_cols) )
  sep_table = spark.table('crisp_sep2021.' + table_name).select(join_cols)
  jan_table = spark.table('crisp_jan2022_update.' + table_name).select(join_cols)
  print('sep2021 table count: ' + str(sep_table.count() ) )
  print('jan2022 table count: ' + str(jan_table.count() ) )
  comb = sep_table.join(jan_table, on = join_cols, how = 'inner')
  print('inner joined table count: ' + str(comb.count() ) )
  comb = sep_table.join(jan_table, on = join_cols, how = 'outer')
  print('outer joined table count: ' + str(comb.count() ) )
  print()

join_compare('person', ['person_id', 'year_of_birth'])
join_compare('visit_occurrence', ['visit_occurrence_id', 'person_id', 'visit_source_value', 'visit_start_date'])
join_compare('measurement', ['measurement_id', 'person_id', 'measurement_concept_id', 'measurement_date'])
join_compare('condition_occurrence', ['condition_occurrence_id', 'person_id', 'condition_concept_id', 'condition_start_date'])
join_compare('death', ['death_date', 'person_id'])
join_compare('procedure_occurrence', ['procedure_occurrence_id', 'person_id', 'procedure_concept_id', 'procedure_date'])
join_compare('observation', ['observation_id', 'person_id', 'observation_concept_id', 'observation_date'])
join_compare('drug_exposure', ['drug_exposure_id', 'person_id', 'drug_concept_id', 'drug_exposure_start_date'])

# COMMAND ----------

# Is it possible to match up people to people in the different projections using source_values and no randomly generated ids of any sort? 
join_compare('person', ['person_source_value', 'year_of_birth', 'month_of_birth', 'day_of_birth', 'gender_source_value', 'race_source_value', 'ethnicity_source_value'])
# Nope. 

# COMMAND ----------

