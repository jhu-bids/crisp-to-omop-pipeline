# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the Person Table, including the number of patients, and gender/race breakdowns. 
# MAGIC
# MAGIC Hoping to get: patients with Covid, Urgent Care Visits, ED visits, hospital stays, ICU stays, ICU stays with MV, and mortality. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 15 Mar 2022
# MAGIC
# MAGIC Runtime:
# MAGIC

# COMMAND ----------


# Package setup
import numpy as np
import pandas as pd
import os
import matplotlib.pyplot as plt

# Data imports. 

# person = spark.table('crisp_sep2021.person')
person = spark.table('crisp_jan2022.person')
person = person.select("*").toPandas()
display(person)

# Load in relevant concept_ids and tack them on to be human readable. 
concepts = spark.table('omop_vocab_20210727.concept').select('concept_id', 'concept_name')
concepts = concepts.select("*").toPandas()

# COMMAND ----------

# Histogram function
def make_hists(series_data, title, xlabel, ylabel, bins=None):
    # Hist with raw counts.
    plt.figure()
    data_len = len(series_data.dropna())
    plt.title(title + ', data points: ' + str(data_len))
    plt.xlabel(xlabel)
    plt.ylabel(ylabel)
    if bins != None:
      plt.bins(bins)
    series_data.hist()
    
    # Hist with proportions.
    plt.figure()
    plt.title(title + ', data points: ' + str(data_len))
    plt.xlabel(xlabel)
    plt.ylabel('Proportion in Bin')
    if bins != None:
      plt.bins(bins)
    series_data.hist(density = False, weights = np.ones(data_len) / data_len)

# Value counts and proportions function
def val_counts_props(series_data):
  counts = series_data.value_counts(dropna=False).rename('Counts')
  prop = (counts/counts.sum()).rename('Proportion')
  df_counts = pd.DataFrame(data = [counts, prop]).transpose()
  return df_counts

# COMMAND ----------

# Get number of unique patients, gender age and race breakdown.
print('unique pats: ' + str(person['person_id'].nunique()))
  

# COMMAND ----------

# Gender

# Get raw options.
# gender_options = person['mapped_gender'].value_counts()
spark.createDataFrame(gender_options.reset_index()).write.saveAsTable("gender_options", description = "Creating a table that shows the prevalence of raw gender mappings, for use in creating a dict that converts these raw data into either male, female, or nan.")
# print(gender_options)

# Made a table out of the below called gender_mapping

# Dict for converting into 3 buckets: male, female, and nan.
gender_dict = {'F':'female', 'M':'male', 'U':np.nan, '':np.nan, 'O':np.nan, 'f':'female', 'm':'male', 'UN':np.nan, 
               'Female':'female', 'N':np.nan, 'Male':'male', 'u':np.nan, 'A':np.nan, 'X':np.nan, '1':np.nan, 
               'I Do Not Wish to Answer':np.nan, 'I':np.nan, 'Undisclosed':np.nan, '2':np.nan, 'female':'female', 
               '7':np.nan, '6':np.nan, '4':np.nan, 'MALE':'male', 'FEMALE':'female', '9':np.nan, 'M':'male', 
               'male':'male', '5':np.nan, 'L':np.nan, 'D':np.nan, ',':np.nan, 'FE':np.nan, 'n':np.nan, 
               'I DO NOT WISH TO ANSWER':np.nan, 'MALE(M)':'male', 'B':np.nan, 'G':np.nan, 'Unknown':np.nan, 
               'w':np.nan, 'NONBINARY':np.nan, '8':np.nan, '3':np.nan}
person.loc[:, 'mapped_gender'] = person['mapped_gender'].apply(gender_dict.get)
val_counts_props(person['mapped_gender'])

# COMMAND ----------

# Approximate age right now. Will have to calculate at hospital admission and such later.
age = 2022 - person['year_of_birth']
# look at raw data.
# person['year_of_birth'].hist()

# Remove implausible values and count how many there are. 
bad_age_idx = age[age < 0].index
age[bad_age_idx] = np.nan
bad_age_idx = (age[age > 120]).index
age.loc[bad_age_idx] = np.nan
print('People with bad age data: ' + str(pd.isnull(age).sum()))

make_hists(age, 'Age Distribution', 'Age (years)', '# of People')


# COMMAND ----------

# Race/Ethnicity
# Find relevant concept_ids.
# print(person['race_concept_id'].value_counts())
race_concept_ids = person['race_concept_id'].unique()
# print(person['ethnicity_concept_id'].value_counts())
ethn_concept_ids = person['ethnicity_concept_id'].unique()

rel_concepts_race = concepts[concepts['concept_id'].isin(race_concept_ids)].copy()
rel_concepts_race.rename(columns = {'concept_name':'race'}, inplace=True)
# rel_concepts_ethn = concepts[concepts['concept_id'].isin(ethn_concept_ids)]

race = person[['person_id', 'race_concept_id']].merge(rel_concepts_race, left_on = 'race_concept_id', right_on='concept_id', how='outer')
val_counts_props(race['race'])

# Confirmed ethnicity concepts are just about hispanic vs non hispanic, discarding as likely not relevant for ML prediction. 


# COMMAND ----------



# COMMAND ----------

