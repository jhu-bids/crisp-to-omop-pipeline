# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to find which patients had COVID testing/diagnoses, get the result, and when it was done, and extract time frames for the year before the Covid test. Then, it will find which patients died in the next 30 days. 
# MAGIC
# MAGIC Primary keys per sample in the final labels are person_id and obs_end. 
# MAGIC
# MAGIC Also creates under and over sampled versions of the labelspace to deal with extreme class imbalance.
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 9 Nov 2022
# MAGIC
# MAGIC Runtime: 10 min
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
# MAGIC CREATE OR REPLACE VIEW pos_covid_tests_v2 AS (
# MAGIC SELECT DISTINCT 
# MAGIC meas.person_id, 
# MAGIC meas.measurement_date, 
# MAGIC meas.value_source_value, 
# MAGIC meas.unit_source_value, 
# MAGIC conc.concept_code AS LOINC, 
# MAGIC conc.concept_name, 
# MAGIC visit.visit_source_value, 
# MAGIC visit.care_site_id--,
# MAGIC -- visit.provider_id
# MAGIC FROM crisp_jan2022_update.measurement AS meas 
# MAGIC -- Get LOINC codes.
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = meas.measurement_source_concept_id 
# MAGIC -- Get visit types. 
# MAGIC -- LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON meas.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN default.meas_to_visits_and_types AS visit ON meas.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC WHERE meas.measurement_date > '2020-03-01' AND 
# MAGIC -- Get just covid testing. 
# MAGIC conc.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') AND 
# MAGIC -- just get positive covid tests.
# MAGIC meas.value_source_value IN ('Positive', 'Detected', 'Abnormal', 'Reactive')
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find visits with covid confirmed as part of that visit either by condition data or by observation data. 
# MAGIC
# MAGIC CREATE OR REPLACE VIEW pos_covid_visits AS ( 
# MAGIC
# MAGIC -- Get covid positive visits based on conditions. 
# MAGIC WITH visits_from_cond AS (
# MAGIC SELECT cond.visit_occurrence_id, cond.person_id, visit.visit_start_date, visit.care_site_id
# MAGIC FROM crisp_jan2022_update.condition_occurrence cond 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC WHERE conc.concept_code IN ('U07.1', 'B34.2', 'B92.29', 'B97.21', 'J12.81', 'J12.82') 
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
# MAGIC )
# MAGIC
# MAGIC
# MAGIC
# MAGIC -- Put together all 2 sources of covid positive visits. 
# MAGIC SELECT visits_from_cond.visit_occurrence_id, visits_from_cond.person_id, visits_from_cond.visit_start_date AS measurement_date, visits_from_cond.care_site_id 
# MAGIC FROM visits_from_cond
# MAGIC UNION
# MAGIC SELECT visits_from_obs.visit_occurrence_id, visits_from_obs.person_id, visits_from_obs.visit_start_date AS measurement_date, visits_from_obs.care_site_id 
# MAGIC FROM visits_from_obs
# MAGIC
# MAGIC )

# COMMAND ----------

# Get cohort of patients that tested positive for covid at some point. 
# tests = spark.table('pos_covid_tests_v2').select('person_id', 'measurement_date')
tests = spark.table('pos_covid_tests_v2').select('person_id', 'measurement_date').distinct()
visits = spark.table('pos_covid_visits').select('person_id', 'measurement_date').distinct()
both = tests.union(visits)
display(both)

# How many positive covid tests were there? 
print('positive covid tests: ' + str( both.count() ) )

# Get distinct patients, with earliest covid test.
both = both.groupBy('person_id').agg(min('measurement_date').alias('init_covid_date'))

# Create observation window columns and outcome windows. 

# How many positive covid tests were there? How many unique patients?
print('positive covid tests: ' + str( both.count() ) )
print('Unique patients with positive covid tests: ' + str( both.select('person_id').distinct().count() ) )
display(both)
# Get time period to look for death. 
windows = both.withColumn('outcome_start', col('init_covid_date'))
windows = windows.withColumn('outcome_end', date_add( col('init_covid_date'), 30) )

# Observation windows are just 1 year before covid test to date of positive covid test. 
windows = windows.withColumn('obs_start', date_sub( col('init_covid_date'), 365) )
windows = windows.withColumn('obs_end', col('init_covid_date') )

display(windows)

# COMMAND ----------

# Find deaths that occurred within 30 days of first COVID. 
# Assumes that deaths in our death table were related to COVID, otherwise the numbers don't make much sense. 
death = spark.table('crisp_jan2022_update.death').select('person_id', 'death_date')

# Combine with outcome time windows.
labels = windows.join(death, on = 'person_id', how = 'left')
labels = labels.orderBy(['person_id', 'init_covid_date'])

# Assign label where there was death within 30 days of that row's first covid positivity.
labels = labels.withColumn('label', ((col('death_date') >= col('obs_start')) & (col('death_date') <= col('obs_end'))).cast('integer'))

# For those without death date listed, assume they didn't die from COVID.
labels = labels.fillna(0)

# Print total number of samples. 
print('total samples: ' + str(labels.count()))
print('unique patients: ' + str(labels.select('person_id').distinct().count()))

# Ensure that person_id is in int. 
labels = labels.withColumn('person_id', col('person_id').cast('int'))



# Save off label as table.
labels.write.mode("overwrite").saveAsTable("pos_cov_test_pred_death.labels")
display(labels)

# COMMAND ----------

# Make balanced/modified versions of the labels. 
labels = spark.table("pos_cov_test_pred_death.labels")

# Just undersampling to 50-50.
undersamp = labels.sampleBy("label", fractions={0: 0.00704303833561408, 1: 1}, seed=0)
undersamp.write.mode("overwrite").saveAsTable("pos_cov_test_pred_death.labels_under")
display(undersamp)

# Just undersampling to 20-80.
undersamp_20 = labels.sampleBy("label", fractions={0: 0.011268861336982528, 1: 1}, seed=0)
undersamp_20.write.mode("overwrite").saveAsTable("pos_cov_test_pred_death.labels_under20")
display(undersamp_20)

# Just oversampling.
just_neg = labels.where(col('label') == 0)
just_pos = labels.where(col('label') == 1)
just_pos = just_pos.withColumn('n', lit(142))
just_pos = just_pos.withColumn('n', expr('explode(array_repeat(n,int(n)))'))
just_pos = just_pos.drop('n')
oversamp = just_neg.union(just_pos)
oversamp.write.mode("overwrite").saveAsTable("pos_cov_test_pred_death.labels_over")
display(oversamp)

# Mixed approach. 
mixed = labels.sampleBy("label", fractions={0: 0.5, 1: 1}, seed=0)
just_neg = mixed.where(col('label') == 0)
just_pos = mixed.where(col('label') == 1)
just_pos = just_pos.withColumn('n', lit(71))
just_pos = just_pos.withColumn('n', expr('explode(array_repeat(n,int(n)))'))
just_pos = just_pos.drop('n')
mixed = just_neg.union(just_pos)
mixed.write.mode("overwrite").saveAsTable("pos_cov_test_pred_death.labels_mixed")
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
val_counts_props(undersamp_20, 'label')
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
  
time_dist('pos_cov_test_pred_death.labels')  
time_dist('pos_cov_test_pred_death.labels_under')
time_dist('pos_cov_test_pred_death.labels_under20')
time_dist('pos_cov_test_pred_death.labels_over')
time_dist('pos_cov_test_pred_death.labels_mixed')



# COMMAND ----------

# MAGIC %sql
# MAGIC -- CREATE SCHEMA pos_cov_test_pred_death
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.labels

# COMMAND ----------

