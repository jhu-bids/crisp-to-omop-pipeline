# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the distribution of visits/procedures/drugs exposures (vaccines)/conditions/deaths/measurements/observations documented by year (2018, 2019, 2020, 2021). 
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

# visit = spark.table('crisp_sep2021.visit_occurrence').select('visit_start_date', 'person_id')
# cond = spark.table('crisp_sep2021.condition_occurrence').select('condition_start_date', 'person_id')
# death = spark.table('crisp_sep2021.death').select('death_date', 'person_id')
# drug = spark.table('crisp_sep2021.drug_exposure').select('drug_exposure_start_date', 'person_id')
# proc = spark.table('crisp_sep2021.procedure_occurrence').select('procedure_date', 'person_id')
# obs = spark.table('crisp_sep2021.observation').select('observation_date', 'person_id')
# meas = spark.table('crisp_sep2021.measurement').select('measurement_date', 'person_id')

visit = spark.table('crisp_jan2022.visit_occurrence').select('visit_start_date', 'person_id')
cond = spark.table('crisp_jan2022.condition_occurrence').select('condition_start_date', 'person_id')
death = spark.table('crisp_jan2022.death').select('death_date', 'person_id')
drug = spark.table('crisp_jan2022.drug_exposure').select('drug_exposure_start_date', 'person_id')
proc = spark.table('crisp_jan2022.procedure_occurrence').select('procedure_date', 'person_id')
obs = spark.table('crisp_jan2022.observation').select('observation_date', 'person_id')
meas = spark.table('crisp_jan2022.measurement').select('measurement_date', 'person_id')


display(visit)

# Load in relevant concept_ids and tack them on to be human readable. 
# concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name')

# COMMAND ----------

# Get the breakdown of each data type by year, and how many unique patients per year per data type. 
tables = [visit, cond, death, drug, meas, obs, proc]
years = [2018, 2019, 2020, 2021]
# DataFrame to save off results to. 
results = pd.DataFrame(index=years)
for table in tables:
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

results = spark.createDataFrame(results.reset_index().rename(columns={'index':'year'}))
display(results)

# COMMAND ----------



# COMMAND ----------

# Analyze specific visit types per year. 
# visit = spark.table('crisp_sep2021.visit_occurrence').select('visit_start_date', 'person_id', 'visit_source_value')
visit = spark.table('crisp_jan2022.visit_occurrence').select('visit_start_date', 'person_id', 'visit_source_value')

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

