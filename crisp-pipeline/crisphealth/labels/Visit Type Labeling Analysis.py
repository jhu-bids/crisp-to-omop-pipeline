# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make labels out of the visit type data, including binary flags for ED visits, outpatient stays, or inpatient stays, and also numbers of each of those in case that's the preferred label. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 5 Apr 2022
# MAGIC
# MAGIC Runtime: 20 min
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Data imports. 

visit = spark.table('crisp_sep2021.visit_occurrence').select('person_id', 'visit_source_value', 'visit_start_date', 'visit_end_date')
# display(visit)

# COMMAND ----------

# Count up number of types of visits per person per year.

# Get unique patients in that time frame. 
people = visit.select('person_id').distinct()

# Once methodology determined, filter down to just Covid related visits. 

for filt_year in [2018, 2019, 2020, 2021]:
  # Filter out data based on labeling scheme. 
  temp_year = visit.where( (year(col('visit_start_date')) == filt_year) | (year(col('visit_end_date')) == filt_year) )
  
  # Pull counts of any visit type in that year.
  temp = temp_year.groupBy('person_id').count()
  people = people.join(temp.withColumnRenamed('count', 'all_visit_types_count-' + str(filt_year)), on='person_id', how='left')
  # Fill in NULLs with 0 because they didn't have any of that label. 
  people = people.fillna(0)
  
  # Pull counts of bucketed ED, inpatient, outpatient, or observation data separately in that year.
  label_types = ['ED', 'Inpatient', 'Outpatient', 'Observation']
  for label in label_types:
  #   print(label)
    temp = temp_year.select('person_id', 'visit_source_value')
    # Just get data that had relevant visit types.
    temp = temp.where(col('visit_source_value').contains(label))
    # Count up how many there were per patient. 
    temp = temp.groupBy('person_id').count()
    # Bring back patients who didn't have any.
    people = people.join(temp.withColumnRenamed('count', 'all_' + label + '_count-' + str(filt_year)), on='person_id', how='left')
    # Fill in NULLs with 0 because they didn't have any of that label. 
    people = people.fillna(0)

  # Pull exact counts of each raw type of visit in that year. 
  label_types =   ['Outpatient', 'Outpatient with ED', 'Inpatient', 'Inpatient with ED', 'Observation', 'Chronic patient', 'Chronic patient with ED']
  for label in label_types:
  #   print(label)
    temp = temp_year.select('person_id', 'visit_source_value')
    # Just get data that had relevant visit types.
    temp = temp.where(col('visit_source_value') == label)
    # Count up how many there were per patient. 
    temp = temp.groupBy('person_id').count()
    # Bring back patients who didn't have any.
    people = people.join(temp.withColumnRenamed('count', 'raw_' + label + '_count-' + str(filt_year)), on='person_id', how='left')
    # Fill in NULLs with 0 because they didn't have any of that label. 
    people = people.fillna(0)
    
display(people)

# COMMAND ----------

# Find out how many people had types of stays in both 2018 and 2019, 2019 and 2020, 2020 and 2021. 
# Get unique column names without the year at the end. 
col_types = people.schema.names.copy()
col_types.remove('person_id')
col_types = [col_name.split('-')[0] for col_name in col_types]
col_types = set(col_types)
print(col_types)

# Panda df to save proportions to.
results_df = pd.DataFrame()

# loop through pairs of years and check for content in both relevant columns for each unique column name. 
for filt_year in [2018, 2019, 2020]:
  next_year = filt_year + 1
  print(next_year)
  for col_type in col_types:
    # Get relevant columns for these years.
    before_col = col_type + '-' + str(filt_year)
    after_col = col_type + '-' + str(next_year)
    before_data = people[before_col]
    after_data = people[after_col]
    
    # Check if they both have that kind of visit. 
    both_col_name = col_type + '-' + str(filt_year) + '&' + str(next_year)
    people = people.withColumn(both_col_name, 
                              (before_data > 0) & (after_data > 0) )
    
    # Pull what proportion of patients had that kind of visit in both years. 
    prop = ( people.where( col(both_col_name) == True ).count() )/4349184
    results_df.loc[both_col_name, 'Proportion'] = prop

# loop through triplets of years and check for content in both relevant columns for each unique column name. 
for filt_year in [2018, 2019]:
  next_year = filt_year + 1
  next_next_year = filt_year + 2
  print(next_year)
  for col_type in col_types:
    # Get relevant columns for these years.
    before_col = col_type + '-' + str(filt_year)
    middle_col = col_type + '-' + str(next_year)
    after_col = col_type + '-' + str(next_next_year)
    before_data = people[before_col]
    middle_data = people[middle_col]
    after_data = people[after_col]
    
    # Check if they both have that kind of visit. 
    both_col_name = col_type + '-(' + str(filt_year) + ' | ' + str(next_year) + ') & ' + str(next_next_year)
    people = people.withColumn(both_col_name, 
                              ( (before_data > 0) | (middle_data > 0) ) & (after_data > 0) )
    
    # Pull what proportion of patients had that kind of visit in both years. 
    prop = ( people.where( col(both_col_name) == True ).count() )/4349184
    results_df.loc[both_col_name, 'Proportion'] = prop
    
results_df.reset_index(inplace=True)
display(results_df)

# COMMAND ----------

display(people)

# COMMAND ----------

# How many patients had an inpatient stay in a year, and some sort of visit in the years before? 

# Among people with inpatient visits in 2020, how many had visits in 2018 or 2019?
people = people.withColumn('any_visit_in_2018_2019_inpatient_in_2020', 
                          ( col('all_visit_types_count-2018&2019') ) & (col('all_Inpatient_count-2020') > 0) )
inpats_in_2020 = people.where( col('all_Inpatient_count-2020') > 0 ).select('person_id').distinct().count()

# Pull what proportion of patients had that kind of visit in both years. 
prop = ( people.where( col('any_visit_in_2018_2019_inpatient_in_2020') == True ).count() )/inpats_in_2020
results_df.loc[inpats_in_2020, 'Proportion'] = prop
print('Among people with inpatient visits in 2020, how many had visits in 2018 or 2019?')
print(prop)

# Among people with inpatient visits in 2021, how many had visits in 2018, 2019, or 2020?
people = people.withColumn('any_visit_in_2018_2019_2020_inpatient_in_2021', 
                          ( col('all_visit_types_count-2018&2019') | (col('all_visit_types_count-2020') > 0) ) & (col('all_Inpatient_count-2021') > 0) )
inpats_in_2021 = people.where( col('all_Inpatient_count-2021') > 0 ).select('person_id').distinct().count()

# Pull what proportion of patients had that kind of visit in both years. 
prop = ( people.where( col('any_visit_in_2018_2019_2020_inpatient_in_2021') == True ).count() )/inpats_in_2020
results_df.loc[inpats_in_2021, 'Proportion'] = prop
print('Among people with inpatient visits in 2021, how many had visits in 2018, 2019, or 2020?')
print(prop)

# COMMAND ----------

