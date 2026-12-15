# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the measurement Table, including the number of patients, and measurement type breakdowns.  
# MAGIC
# MAGIC It uses the LOINC Complete Groupings made by the LOINC group, available at https://loinc.org/groups/#:~:text=A%20LOINC%20Group%20is%20sets,file%20to%20evolve%20over%20time.
# MAGIC Use the GroupLoincTerms file to find the relevant LOINC Codes for each group, and the Group file to find the names of each group. Most groups aren't useful. 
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
import matplotlib.pyplot as plt
from pyspark.sql.functions import *

# COMMAND ----------

# Data imports. 

meas = spark.table('crisp_jan2022_update.measurement').select( 'person_id', 'measurement_concept_id','measurement_type_concept_id', 
                                                       'operator_concept_id', 'value_as_concept_id', 'unit_concept_id', 
                                                       'measurement_source_value', 'measurement_source_concept_id', 
                                                       'unit_source_value', 'value_source_value', 'target_concept_name', 'visit_occurrence_id')
display(meas)

# Load in relevant concept_ids and tack them on to be human readable. 
concepts = spark.table('omop_vocab.concept').select('concept_id', 'concept_name')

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

# Get number of unique patients that are in the table and how many measurements they had. 
persons_w_meas = meas.groupBy('person_id').count().orderBy('count')
print('unique patients: ' + str(persons_w_meas.count()))
# 1,196,614 patients (27.5% of CRISP patients) had a measurement documented.

pd_meas_count = persons_w_meas.select('count').toPandas()['count']
make_hists(pd_meas_count, 'Measurements Per Person that had any', 'Total People in Hist', '# of Measurements', '# of People')
# Looking at zoomed in section of histogram. 
meas_num_cutoff = 500
make_hists(pd_meas_count[pd_meas_count <= meas_num_cutoff], 'Measurements Per Person that had any (<=' + str(meas_num_cutoff) + ' Measurements only)', 'Total Patients in Hist', '# of Measurements', '# of People')
print('Median [IQR] Measurements per person: ' + str(pd_meas_count.median()) + '[' + str(pd_meas_count.quantile(0.25)) + ', ' + str(pd_meas_count.quantile(0.75)) + ']')

total_meas = int(pd_meas_count.sum())
print('Total # of Measurements: ' + str(total_meas))


# COMMAND ----------

# Unique types of measurement exposures, and how many there are of each documented. 

def get_counts_w_concept_name(df, concepts, col_name, total):
  df = df.groupBy(col_name).count().orderBy('count')
  # Tack on concept_name of these ids. 
  df = df.join(concepts.withColumnRenamed('concept_id', col_name), on=col_name, how='inner')
  df = df.sort(col('count').desc())
  df = df.withColumn('proportion', (col('count')/total))
  display(df)
  return df

meas_types_counts = get_counts_w_concept_name(meas, concepts, 'measurement_concept_id', total_meas)
# measurement_concept_id identifies the type of measurement. Most of these look like labs. 

# get_counts_w_concept_name(meas, concepts, 'measurement_type_concept_id', total_meas)
# measurement_type_concept_id all is EHR. 

# get_counts_w_concept_name(meas, concepts, 'operator_concept_id', total_meas)
# operator_concept_id contains no data. 

# get_counts_w_concept_name(meas, concepts, 'value_as_concept_id', total_meas)
# value_as_concept_id gives a string description of the lab value's meaning, such as normal, high, low, abnormal, etc. 

# get_counts_w_concept_name(meas, concepts, 'unit_concept_id', total_meas)
# unit_concept_id contains the unit, although concept names also have unit info from what I see. 

meas_source_counts = get_counts_w_concept_name(meas, concepts, 'measurement_source_concept_id', total_meas)
# # measurement_source_concept_id is similar to measurement_concept_id, with a little more detail. 
meas_source_counts = meas_source_counts.withColumnRenamed('count', 'unique measurements')
meas_source_counts = meas_source_counts.withColumnRenamed('proportion', 'proportion of unique measurements') 


#Look at data that's in string form.

# meas_source_counts = val_counts_props(meas, 'measurement_source_value')
# measurement_source_value contains strings of concept names but more specific than measurement_source_value, along with codes. 
# Has a lot more missing data though, compared to measurement_source_concept_id being joined with concept names.

# val_counts_props(meas, 'unit_source_value')
# unit_source_value contains unit strings tied to concept_ids. 

# val_counts_props(meas, 'value_source_value')
# value_source_value contains raw numerical values. 

# val_counts_props(meas, 'target_concept_name')
# target_concept_name entirely NULL.

# val_counts_props(meas, 'measurement_concept_name')
# measurement_concept_name is entirely NULL.

# How many different measurements are there? 
# Unique measurements: 6,669
# Unique measurements (Source): 6720
print('Unique measurements: ' + str(meas_types_counts.count()))
print('Unique measurements (Source): ' + str(meas_source_counts.count()))

# Going to use the measurement_source_concept_id. 


# COMMAND ----------

# Find how many patients had each type of measurement?
meas_pat_counts = meas.select('person_id', 'measurement_source_concept_id').distinct().groupBy('measurement_source_concept_id').count()
meas_pat_counts = meas_pat_counts.withColumnRenamed('count', 'unique patients with measurement')
meas_pat_counts = meas_pat_counts.join(concepts.withColumnRenamed('concept_id', 'measurement_source_concept_id'), on='measurement_source_concept_id', how='inner')
meas_pat_counts = meas_pat_counts.sort(col('unique patients with measurement').desc())
meas_pat_counts = meas_pat_counts.withColumn('proportion of all CRISP patients', col('unique patients with measurement')/4349184)

display(meas_pat_counts)



# COMMAND ----------


# Combine with unique measurement data into one table
both = meas_pat_counts.join(meas_source_counts, on=['measurement_source_concept_id', 'concept_name'], how='outer')
both = both.select('measurement_source_concept_id', 'concept_name', 'unique measurements', 
                   'proportion of unique measurements', 'unique patients with measurement', 
                   'proportion of all CRISP patients')
both = both.sort(col('unique patients with measurement').desc())
display(both)

# COMMAND ----------

# What vocabularies are there in the measurement table?

# ALL MEASUREMENT DATA from SOURCE CONCEPT is in LOINC.

cond = spark.table('crisp_jan2022_update.measurement').select('person_id', 'measurement_source_concept_id')
# Load in relevant concept_ids.
concepts = spark.table('omop_vocab.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')
merged = cond.join(concepts.withColumnRenamed('concept_id', 'measurement_source_concept_id'), on='measurement_source_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find COVID Testing
# MAGIC -- Have confirmed all measurement data is LOINC.
# MAGIC -- cov_concept created in Chris' COVID Disparities 2-9-22 Code and lists all covid related concepts.
# MAGIC
# MAGIC CREATE OR REPLACE VIEW covid_tests AS (
# MAGIC SELECT DISTINCT meas.person_id, meas.measurement_date, meas.value_source_value, meas.unit_source_value, conc.concept_code AS LOINC, conc.concept_name, visit.visit_source_value
# MAGIC FROM crisp_jan2022_update.measurement AS meas 
# MAGIC -- Get LOINC codes.
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = meas.measurement_source_concept_id 
# MAGIC -- Get just covid testing. 
# MAGIC -- INNER JOIN cov_concepts AS covid ON covid.concept_id = conc.concept_id 
# MAGIC -- Get visit types. 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON meas.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC WHERE meas.measurement_date > '2020-03-01' AND 
# MAGIC -- Get just covid testing. 
# MAGIC conc.concept_code IN ('95826-4','98080-5','96764-6','96763-8','96119-3','96094-8','95522-9','95521-1','95425-5','95409-9','95406-5','95209-3','94845-5','94762-2','94760-6','94759-8','94758-0','94757-2','94756-4','94745-7','94646-7','94644-2','94642-6','94640-0','94565-9','94559-2','94558-4','94534-5','94533-7','94532-9','94531-1','94502-2','94500-6','94499-1','94482-7','94481-9','94480-1','94479-3','94316-7','94315-9','94314-2','94309-2','94308-4','94307-6','94306-8','92143-7','88615-0','82164-5','82163-7','82162-9','82161-1','62423-9','41459-9','41458-1','41454-0','41009-2','41005-0','41003-5','41000-1')  
# MAGIC )

# COMMAND ----------

# and what data we have on covid testing, how many people had covid tests, when they happened, what the results of those tests were, and what kind of visit (if any) that it came from.
tests = spark.table('covid_tests').select('*')
display(tests)
val_counts_props(tests, 'visit_source_value')
val_counts_props(tests, ['concept_name', 'LOINC'])
val_counts_props(tests, ['concept_name', 'value_source_value', 'unit_source_value'])
val_counts_props(tests, ['concept_name', 'value_source_value', 'unit_source_value', 'visit_source_value'])
persons_w_test = tests.groupBy('person_id').count().orderBy('count')
print('unique patients with covid tests: ' + str(persons_w_test.count()))

pd_test_count = persons_w_test.select('count').toPandas()['count']
make_hists(pd_test_count, 'Covid Tests Per Person that had any', 'Total People in Hist', '# of Measurements', '# of People')
print('Median [IQR] Covid Tests per person: ' + str(pd_test_count.median()) + ' [' + str(pd_test_count.quantile(0.25)) + ', ' + str(pd_test_count.quantile(0.75)) + ']')


# •	Covid tests have a myriad of different results data, 50% are null, some say positive, some say negative, and some have numbers. 
# •	Some covid related measurements look like antibody tests, not necessarily testing for Covid. Should probably exclude those, which Chris did. Antibody tests have numbers, while covid tests appear to have “positive” Or “negative” or “abnormal” as value. 
# •	Verified Chris’ cov_condition_encounter generating code works and looks good. 


# COMMAND ----------

# Find out what vocabularies the data is in. 

# 100% of measurement data is also originally in LOINC. May need to combine with condition table for featurization of conditions, elixhauser/charlson, and histories. 

meas = spark.table('crisp_jan2022_update.measurement').select('person_id', 'measurement_source_concept_id')
# Load in relevant concept_ids.
concepts = spark.table('omop_vocab.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')
merged = meas.join(concepts.withColumnRenamed('concept_id', 'measurement_source_concept_id'), on='measurement_source_concept_id', how='left')
val_counts_props(merged, 'vocabulary_id')

# COMMAND ----------

# Examine usefulness of LOINC Groups. 
# It uses the LOINC Complete Groupings made by the LOINC group, available at https://loinc.org/groups/#:~:text=A%20LOINC%20Group%20is%20sets,file%20to%20evolve%20over%20time.

# Get the groupings. 
groups = spark.table('default.loinc_groups').join(spark.table('default.group_loinc_terms'), on = 'GroupId', how = 'inner')

# Get the groupings on our data.
merged = merged.join(groups.withColumnRenamed('LoincNumber', 'concept_code'), on = 'concept_code', how = 'inner')
display(groups)

# What kinds of categories of groups do we have? 
top_groups = val_counts_props(merged, ['GroupId', 'Group'])

# Only keep the top 50 groups for featurization. 
top_groups = top_groups.limit(50)
top_groups = top_groups.join(groups, on = ['GroupId', 'Group'], how = 'inner')
top_groups = top_groups.select('GroupId', 'Group', 'LoincNumber')
display(top_groups)
top_groups.write.mode("overwrite").saveAsTable("top_50_loinc_groups")

# COMMAND ----------

# Figure out if all measurements have a linked visit. They do. 
no_visits = spark.table('crisp_jan2022_update.measurement').select('visit_occurrence_id')
no_visits = no_visits.where(col('visit_occurrence_id').isNull() )
print(no_visits.count())


# COMMAND ----------

