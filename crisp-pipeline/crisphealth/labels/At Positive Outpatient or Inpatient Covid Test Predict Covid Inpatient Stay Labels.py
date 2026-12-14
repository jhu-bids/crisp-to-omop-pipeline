# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to find which patients had outpatient COVID testing, get the result, and when it was done, and extract time frames for the year before the Covid test and a month after. Then, it will find which patients had inpatient stays of any sort in the month after, and potentially filter those inpatient stays to just Covid inpatient stays. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 11 Apr 2022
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
# MAGIC SELECT DISTINCT meas.person_id, meas.measurement_date, meas.value_source_value, meas.unit_source_value, conc.concept_code AS LOINC, conc.concept_name, visit.visit_source_value
# MAGIC FROM crisp_sep2021.measurement AS meas 
# MAGIC -- Get LOINC codes.
# MAGIC LEFT JOIN omop_vocab_20210727.concept AS conc ON conc.concept_id = meas.measurement_source_concept_id 
# MAGIC -- Get visit types. 
# MAGIC LEFT JOIN crisp_sep2021.visit_occurrence AS visit ON meas.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC WHERE meas.measurement_date > '2020-03-01' AND 
# MAGIC -- Get just covid testing. 
# MAGIC conc.concept_code IN ('95826-4','98080-5','96764-6','96763-8','96119-3','96094-8','95522-9','95521-1','95425-5','95409-9','95406-5','95209-3','94845-5','94762-2','94760-6','94759-8','94758-0','94757-2','94756-4','94745-7','94646-7','94644-2','94642-6','94640-0','94565-9','94559-2','94558-4','94534-5','94533-7','94532-9','94531-1','94502-2','94500-6','94499-1','94482-7','94481-9','94480-1','94479-3','94316-7','94315-9','94314-2','94309-2','94308-4','94307-6','94306-8','92143-7','88615-0','82164-5','82163-7','82162-9','82161-1','62423-9','41459-9','41458-1','41454-0','41009-2','41005-0','41003-5','41000-1') AND 
# MAGIC -- just get positive covid tests.
# MAGIC meas.value_source_value = 'Positive' AND
# MAGIC -- Get just tests from outpatient visits. 
# MAGIC SUBSTRING(visit.visit_source_value, 1, 10) = 'Outpatient'
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find inpatient visits with covid confirmed as part of that visit either by condition data or by labs. 
# MAGIC
# MAGIC CREATE OR REPLACE VIEW pos_covid_inpat_visits AS ( 
# MAGIC
# MAGIC -- Get covid positive inpatient visits based on conditions. 
# MAGIC WITH visits_from_cond AS (
# MAGIC SELECT cond.visit_occurrence_id, cond.person_id, visit.visit_start_date
# MAGIC FROM crisp_sep2021.condition_occurrence cond 
# MAGIC LEFT JOIN crisp_sep2021.visit_occurrence AS visit ON cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab_20210727.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC WHERE SUBSTRING(visit.visit_source_value, 1, 9) = 'Inpatient' AND (
# MAGIC conc.concept_code = 'U07.1' 
# MAGIC OR conc.concept_code = 'B34.2' 
# MAGIC OR conc.concept_code = 'J12.82' )
# MAGIC GROUP BY cond.visit_occurrence_id, cond.person_id, visit.visit_start_date
# MAGIC )
# MAGIC
# MAGIC -- Get covid positive inpatient visits based on observations. 
# MAGIC
# MAGIC , visits_from_obs AS (
# MAGIC SELECT obs.visit_occurrence_id, obs.person_id, visit.visit_start_date
# MAGIC FROM crisp_sep2021.observation AS obs 
# MAGIC LEFT JOIN crisp_sep2021.visit_occurrence AS visit ON obs.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab_20210727.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC WHERE SUBSTRING(visit.visit_source_value, 1, 9) = 'Inpatient' AND 
# MAGIC (conc.concept_code = 'U07.1' 
# MAGIC OR conc.concept_code = 'B34.2' 
# MAGIC OR conc.concept_code = 'J12.82' )
# MAGIC GROUP BY obs.visit_occurrence_id, obs.person_id, visit.visit_start_date
# MAGIC )
# MAGIC
# MAGIC -- Get covid positive inpatient visits based on measurements.
# MAGIC , visits_from_meas AS (
# MAGIC SELECT DISTINCT meas.visit_occurrence_id, meas.person_id, visit.visit_start_date
# MAGIC FROM crisp_sep2021.measurement AS meas 
# MAGIC -- Get LOINC codes.
# MAGIC LEFT JOIN omop_vocab_20210727.concept AS conc ON conc.concept_id = meas.measurement_source_concept_id 
# MAGIC -- Get visit types. 
# MAGIC LEFT JOIN crisp_sep2021.visit_occurrence AS visit ON meas.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC WHERE meas.measurement_date > '2020-03-01' AND 
# MAGIC -- Get just covid testing. 
# MAGIC conc.concept_code IN ('95826-4','98080-5','96764-6','96763-8','96119-3','96094-8','95522-9','95521-1','95425-5','95409-9','95406-5','95209-3','94845-5','94762-2','94760-6','94759-8','94758-0','94757-2','94756-4','94745-7','94646-7','94644-2','94642-6','94640-0','94565-9','94559-2','94558-4','94534-5','94533-7','94532-9','94531-1','94502-2','94500-6','94499-1','94482-7','94481-9','94480-1','94479-3','94316-7','94315-9','94314-2','94309-2','94308-4','94307-6','94306-8','92143-7','88615-0','82164-5','82163-7','82162-9','82161-1','62423-9','41459-9','41458-1','41454-0','41009-2','41005-0','41003-5','41000-1') AND 
# MAGIC -- just get positive covid tests.
# MAGIC meas.value_source_value = 'Positive' AND
# MAGIC -- Get just tests from outpatient visits. 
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
tests = spark.table('pos_covid_tests').select('*')

# How many positive covid tests were there? How many unique patients?
print('positive covid tests: ' + str( tests.count() ) )
print('Unique patients with positive covid tests: ' + str( tests.select('person_id').distinct().count() ) )

# Get time period to look for covid inpatient stays. 
labels = tests.withColumn('outcome_start', col('measurement_date'))
labels = labels.withColumn('outcome_end', date_add( col('measurement_date'), 30) )

# Observation windows are just 1 year before covid test to 1 week before covid test (to allow for claims processing). 
labels = labels.withColumn('obs_start', date_sub( col('measurement_date'), 365) )
labels = labels.withColumn('obs_end', date_sub( col('measurement_date'), 7) )


display(labels)



# COMMAND ----------

# Pull outcome label, based on inpatient stay (filtered by Covid) within 1 month. 

# Pull relevant visits
covid_inp = spark.table('pos_covid_inpat_visits').orderBy('person_id')
display(covid_inp)

# Combine with outcome time windows, keeping all covid tests. 
labels = labels.join(covid_inp, on = 'person_id', how = 'left')

# Define new column indicating if they had covid positive inpatient stay within 1 month. 
labels = labels.withColumn('label', ( ( col('visit_start_date') >= col('outcome_start') ) & ( col('visit_start_date') <= col('outcome_end') ) ).cast("integer") )
                           
# Get max of that column per person as a final label.
labels = labels.select('person_id', 'obs_start', 'obs_end', 'outcome_start', 'outcome_end', 'label').groupBy(['person_id', 'obs_start', 'obs_end', 'outcome_start',  'outcome_end', ]).agg(max('label').alias('label') )
# For positive covid tests that didn't have any covid inpatient stays at all, fill in a 0 for label.
labels = labels.fillna(0)
labels = labels.orderBy('person_id')

# Save off label as table.
labels.write.mode("overwrite").saveAsTable("pos_out_cov_test_pred_cov_inpat.labels")
display(labels)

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

# COMMAND ----------

# Redo the label generation using all covid positive tests, not just outpatient ones. Will need to check if visit source of covid test is inpatient stay, in which case label will also be 1. 