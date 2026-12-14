# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to find which patients had outpatient COVID testing, get the result, and when it was done, and extract time frames for the year before the Covid test and a month after. Then, it will find which patients had Covid inpatient stays within that month after.  Feature data from within 1 week before a covid inpatient stay used for labeling was excluded to be extra cautious about information leakage. 
# MAGIC
# MAGIC V3 now also removes samples that are within 14 days of each other from the same patient.
# MAGIC
# MAGIC Primary keys per sample in the final labels are person_id and obs_end. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 11 Apr 2022
# MAGIC
# MAGIC Major edit: 15 July 2022 to convert to the Jan 2022 update dataset. 
# MAGIC
# MAGIC Runtime: 5 min
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find outpatient positive COVID Testing
# MAGIC -- Have confirmed all measurement data is LOINC.
# MAGIC -- cov_concept created in Chris' COVID Disparities 2-9-22 Code and lists all covid related concepts.
# MAGIC
# MAGIC CREATE OR REPLACE VIEW pos_covid_tests AS (
# MAGIC SELECT DISTINCT meas.person_id, meas.measurement_date, meas.value_source_value, conc.concept_code AS LOINC, conc.concept_name, visit.visit_source_value
# MAGIC FROM crisp_jan2022_update.measurement AS meas 
# MAGIC -- Get LOINC codes.
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = meas.measurement_source_concept_id 
# MAGIC -- Get visit types. 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON meas.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC WHERE meas.measurement_date > '2020-03-01' AND 
# MAGIC -- Get just covid testing. 
# MAGIC conc.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') AND 
# MAGIC -- just get positive covid tests.
# MAGIC meas.value_source_value IN ('Positive', 'Detected', 'Abnormal', 'Reactive') AND
# MAGIC -- Get just tests from outpatient visits. 
# MAGIC SUBSTRING(visit.visit_source_value, 1, 10) = 'Outpatient'
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find visits with covid confirmed as part of that visit either by condition data or by observation data. 
# MAGIC
# MAGIC CREATE OR REPLACE VIEW pos_out_covid_visits AS ( 
# MAGIC
# MAGIC -- Get covid positive visits based on conditions. 
# MAGIC WITH visits_from_cond AS (
# MAGIC SELECT cond.visit_occurrence_id, cond.person_id, visit.visit_start_date, visit.care_site_id
# MAGIC FROM crisp_jan2022_update.condition_occurrence cond 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC WHERE conc.concept_code IN ('U07.1', 'B34.2', 'B92.29', 'B97.21', 'J12.81', 'J12.82')
# MAGIC AND SUBSTRING(visit.visit_source_value, 1, 10) = 'Outpatient'
# MAGIC )
# MAGIC
# MAGIC -- Get covid positive visits based on observations. 
# MAGIC
# MAGIC , visits_from_obs AS (
# MAGIC SELECT obs.visit_occurrence_id, obs.person_id, visit.visit_start_date, visit.care_site_id
# MAGIC FROM crisp_jan2022_update.observation AS obs 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON obs.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC WHERE conc.concept_code IN ('U07.1', 'B34.2', 'B92.29', 'B97.21', 'J12.81', 'J12.82') 
# MAGIC AND SUBSTRING(visit.visit_source_value, 1, 10) = 'Outpatient'
# MAGIC )
# MAGIC
# MAGIC -- Put together all 2 sources of covid positive outpatient visits. 
# MAGIC SELECT visits_from_cond.visit_occurrence_id, visits_from_cond.person_id, visits_from_cond.visit_start_date AS measurement_date, visits_from_cond.care_site_id 
# MAGIC FROM visits_from_cond
# MAGIC UNION
# MAGIC SELECT visits_from_obs.visit_occurrence_id, visits_from_obs.person_id, visits_from_obs.visit_start_date AS measurement_date, visits_from_obs.care_site_id 
# MAGIC FROM visits_from_obs
# MAGIC
# MAGIC )

# COMMAND ----------

display(spark.table('pos_covid_tests').select('*').orderBy( col('measurement_date').desc() ) )
print(spark.table('pos_covid_tests').select('*').count())

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find inpatient visits with covid confirmed as part of that visit either by condition data or by labs. 
# MAGIC
# MAGIC CREATE OR REPLACE VIEW pos_covid_inpat_visits AS ( 
# MAGIC
# MAGIC -- Get covid positive inpatient visits based on conditions. 
# MAGIC WITH visits_from_cond AS (
# MAGIC SELECT cond.visit_occurrence_id, cond.person_id, visit.visit_start_date
# MAGIC FROM crisp_jan2022_update.condition_occurrence cond 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC WHERE SUBSTRING(visit.visit_source_value, 1, 9) = 'Inpatient' AND 
# MAGIC conc.concept_code IN ('U07.1', 'B34.2', 'B92.29', 'B97.21', 'J12.81', 'J12.82') 
# MAGIC GROUP BY cond.visit_occurrence_id, cond.person_id, visit.visit_start_date
# MAGIC )
# MAGIC
# MAGIC -- Get covid positive inpatient visits based on observations. 
# MAGIC
# MAGIC , visits_from_obs AS (
# MAGIC SELECT obs.visit_occurrence_id, obs.person_id, visit.visit_start_date
# MAGIC FROM crisp_jan2022_update.observation AS obs 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON obs.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC WHERE SUBSTRING(visit.visit_source_value, 1, 9) = 'Inpatient' AND 
# MAGIC conc.concept_code IN ('U07.1', 'B34.2', 'B92.29', 'B97.21', 'J12.81', 'J12.82') 
# MAGIC GROUP BY obs.visit_occurrence_id, obs.person_id, visit.visit_start_date
# MAGIC )
# MAGIC
# MAGIC -- Get covid positive inpatient visits based on measurements.
# MAGIC , visits_from_meas AS (
# MAGIC SELECT DISTINCT meas.visit_occurrence_id, meas.person_id, visit.visit_start_date
# MAGIC FROM crisp_jan2022_update.measurement AS meas 
# MAGIC -- Get LOINC codes.
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = meas.measurement_source_concept_id 
# MAGIC -- Get visit types. 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON meas.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC WHERE meas.measurement_date > '2020-03-01' AND 
# MAGIC -- Get just covid testing. 
# MAGIC conc.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') AND 
# MAGIC -- just get positive covid tests.
# MAGIC meas.value_source_value IN ('Positive', 'Detected', 'Abnormal', 'Reactive') AND
# MAGIC -- Get just tests from inpatient visits. 
# MAGIC SUBSTRING(visit.visit_source_value, 1, 9) = 'Inpatient'
# MAGIC GROUP BY meas.person_id, meas.visit_occurrence_id, visit.visit_start_date
# MAGIC )
# MAGIC
# MAGIC -- Put together all 3 sources of covid positive inpatient visits. 
# MAGIC SELECT visits_from_cond.visit_occurrence_id, visits_from_cond.person_id, visits_from_cond.visit_start_date FROM visits_from_cond
# MAGIC UNION
# MAGIC SELECT visits_from_obs.visit_occurrence_id, visits_from_obs.person_id, visits_from_obs.visit_start_date FROM visits_from_obs
# MAGIC UNION
# MAGIC SELECT visits_from_meas.visit_occurrence_id, visits_from_meas.person_id, visits_from_meas.visit_start_date FROM visits_from_meas
# MAGIC
# MAGIC )

# COMMAND ----------

# Create observation window columns and outcome labels. 
# tests = spark.table('pos_covid_tests').select('person_id', 'measurement_date')
visits = spark.table('pos_out_covid_visits').select('person_id', 'measurement_date').distinct()
tests = spark.table('pos_covid_tests').select('person_id', 'measurement_date').distinct()
tests = tests.union(visits)

# Get time period to look for covid inpatient stays. 
windows = tests.withColumn('outcome_start', col('measurement_date'))
windows = windows.withColumn('outcome_end', date_add( col('measurement_date'), 30) )

# Observation windows are just 1 year before covid test to 1 week before covid test (to allow for claims processing time and prevent info leakage.)
windows = windows.withColumn('obs_start', date_sub( col('measurement_date'), 365) )
windows = windows.withColumn('obs_end', col('measurement_date') )

display(windows)


# COMMAND ----------

# Pull outcome label, based on inpatient stay (filtered by Covid) within 1 month. 

# Pull relevant visits
covid_inp = spark.table('pos_covid_inpat_visits').orderBy('person_id')
display(covid_inp)

# Combine with outcome time windows, keeping all covid tests. 
labels = windows.join(covid_inp, on = 'person_id', how = 'left')
labels = labels.orderBy(['person_id', 'visit_start_date'])
labels = labels.select('person_id', 'measurement_date','obs_start', 'obs_end', 'outcome_start', 'outcome_end', 'visit_start_date')

# Define new column indicating if the covid positive inpatient stay was within 1 month of that row's positive covid test. 
labels = labels.withColumn('label', ( ( col('visit_start_date') >= col('outcome_start') ) & ( col('visit_start_date') <= col('outcome_end') ) ).cast("integer") )
display(labels)

# Get just rows where there was a positive covid inpatient stay within 1 month of that row's positive covid test. 
labels = labels.where( col('label') == 1 )
display(labels)

# Get earliest relevant inpatient covid visit. 
labels = labels.select('person_id', 'obs_start', 'obs_end', 'outcome_start', 'outcome_end', 'label', 'visit_start_date').groupby('person_id', 'obs_start', 'obs_end', 'outcome_start',  'outcome_end', 'label').agg( min('visit_start_date').alias('first_covid_inpat') )
display(labels)

# Get censoring window start time based on earliest inpatient covid test.
labels = labels.withColumn('week_bef_first_covid_inpat', date_sub( col('first_covid_inpat'), 7) )

# Keep the censoring window start time, or the original obs_end, whichever is earlier.
labels = labels.withColumn('new_obs_end', when( col('obs_end') <= col('first_covid_inpat'), col('obs_end') )
                                         .when( col('first_covid_inpat') <= col('obs_end'), col('first_covid_inpat') ) )
labels = labels.select('person_id', 'obs_start', 'new_obs_end', 'outcome_start', 'outcome_end', 'label').withColumnRenamed('new_obs_end', 'obs_end')

# Bring back positive outpatient covid tests that didn't have any covid inpatient visits.
labels = labels.join(windows, on = ['person_id', 'obs_start', 'obs_end', 'outcome_start', 'outcome_end'], how = 'right')
# For positive covid tests that didn't have any covid inpatient stays at all, fill in a 0 for label.
labels = labels.fillna(0)
labels = labels.select('person_id', 'obs_start', 'obs_end', 'outcome_start', 'outcome_end', 'label').distinct()
labels = labels.orderBy('person_id', 'obs_end')



# COMMAND ----------

# Remove earlier samples that are within 14 days of each other until there are no more. 
labels = labels.toPandas()

# Set up column to check. 
labels['too_close'] = 1
# Loop until there are no more.
while labels['too_close'].max() == True:

  labels['next_obs_end'] = labels['obs_end'].shift(periods = -1) 
  labels['next_person'] = labels['person_id'].shift(periods = -1)

  # Get days between samples.
  labels['days_to_next_obs'] = (labels['next_obs_end'] - labels['obs_end']).dt.total_seconds()/86400

  # Determine if the sample is too close to others. 
  labels['same_person'] = labels['person_id'] == labels['next_person']
  labels['too_close'] = (labels['same_person'] == True) & (labels['days_to_next_obs'] <= 14 )
  labels = labels.query('too_close == False')

# Remove columns that no longer have use.
labels = spark.createDataFrame(labels)
labels = labels.drop('next_obs_end', 'next_person', 'days_to_next_obs', 'same_person', 'too_close')

# How many positive covid tests were there? How many unique patients?
print('positive covid tests: ' + str( labels.count() ) )
print('Unique patients with positive covid tests: ' + str( labels.select('person_id').distinct().count() ) )

# Save off label as table.
labels.write.mode("overwrite").saveAsTable("pos_out_cov_test_pred_cov_inpat_v3.labels")
display(labels)

# COMMAND ----------

# Make balanced version of the labels. 


# Just undersampling to 50-50.
undersamp = labels.sampleBy("label", fractions={0: 0.1189, 1: 1}, seed=0)
undersamp.write.mode("overwrite").saveAsTable("pos_out_cov_test_pred_cov_inpat_v3.labels_under")
display(undersamp)

# # Just undersampling to 20-80.
# undersamp_20 = long_cov.sampleBy("label", fractions={0: 0.02567415, 1: 1}, seed=0)
# undersamp_20.write.mode("overwrite").saveAsTable("pos_out_cov_test_pred_cov_inpat_v3.labels_under20")
# display(undersamp_20)

# Just oversampling.
just_neg = labels.where(col('label') == 0)
just_pos = labels.where(col('label') == 1)
just_pos = just_pos.withColumn('n', lit(8))
just_pos = just_pos.withColumn('n', expr('explode(array_repeat(n,int(n)))'))
just_pos = just_pos.drop('n')
oversamp = just_neg.union(just_pos)
oversamp.write.mode("overwrite").saveAsTable("pos_out_cov_test_pred_cov_inpat_v3.labels_over")
display(oversamp)

# Mixed approach. 
mixed = labels.sampleBy("label", fractions={0: 0.5, 1: 1}, seed=0)
just_neg = mixed.where(col('label') == 0)
just_pos = mixed.where(col('label') == 1)
just_pos = just_pos.withColumn('n', lit(4))
just_pos = just_pos.withColumn('n', expr('explode(array_repeat(n,int(n)))'))
just_pos = just_pos.drop('n')
mixed = just_neg.union(just_pos)
mixed.write.mode("overwrite").saveAsTable("pos_out_cov_test_pred_cov_inpat_v3.labels_mixed")
display(mixed)


# COMMAND ----------

# What's our class imbalance?

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

val_counts_props(labels, 'label')
val_counts_props(undersamp, 'label')
# val_counts_props(undersamp_20, 'label')
val_counts_props(oversamp, 'label')
val_counts_props(mixed, 'label')

# COMMAND ----------

# Time distribution of our samples?
def time_dist(label_space_str):
  times = spark.table(label_space_str).select('obs_end')
  times = times.withColumn('obs_month', month( col('obs_end') ) )
  times = times.withColumn('obs_year', year( col('obs_end') ) ) 
  times = times.groupby(['obs_month', 'obs_year']).count().orderBy('obs_year', 'obs_month')
  display(times)
  
time_dist('pos_out_cov_test_pred_cov_inpat_v3.labels')  
time_dist('pos_out_cov_test_pred_cov_inpat_v3.labels_under')
# time_dist('pos_out_cov_test_pred_cov_inpat_v3.labels_under20')
time_dist('pos_out_cov_test_pred_cov_inpat_v3.labels_over')
time_dist('pos_out_cov_test_pred_cov_inpat_v3.labels_mixed')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CREATE SCHEMA pos_out_cov_test_pred_cov_inpat_v3
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.labels

# COMMAND ----------

