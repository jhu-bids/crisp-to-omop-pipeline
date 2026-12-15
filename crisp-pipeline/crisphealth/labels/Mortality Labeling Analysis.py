# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make labels out of the mortality data, including binary flags for mortality within a set time period. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 6 Apr 2022
# MAGIC
# MAGIC Runtime: 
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

death = spark.table('crisp_sep2021.death').select('person_id', 'death_date')

# Filter down to desired time frame. 
# death = death.where( (col('death_date') < ) & (col(['death_date'] < ) )
                    


# COMMAND ----------

# Count up number deaths per year.

# Once methodology determined, filter down to just Covid related visits. 

for filt_year in [2018, 2019, 2020, 2021]:
  # Filter out data based on labeling scheme. 
  temp_year = death.where( year(col('death_date')) == filt_year )
  print('year: ' + str(filt_year))
  print(temp_year.count())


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

