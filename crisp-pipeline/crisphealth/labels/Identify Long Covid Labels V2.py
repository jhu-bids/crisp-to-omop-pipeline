# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to look over patients who previously had covid, and find which patients had visits of any sort with the long covid ICD 10 code documented and extract observation windows for the year before that.  The goal will be to construct a model that can identify current long covid in patients.
# MAGIC
# MAGIC Optimally will use U09.9, which was active after October 2021. As backup, will use B94.8, which was in use since April 2020 or so. 
# MAGIC
# MAGIC Primary keys per sample in the final labels are person_id and obs_end. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 23 June 2022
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
# MAGIC -- Put together all 2 sources of covid positive inpatient visits. 
# MAGIC SELECT visits_from_cond.visit_occurrence_id, visits_from_cond.person_id, visits_from_cond.visit_start_date AS measurement_date, visits_from_cond.care_site_id 
# MAGIC FROM visits_from_cond
# MAGIC UNION
# MAGIC SELECT visits_from_obs.visit_occurrence_id, visits_from_obs.person_id, visits_from_obs.visit_start_date AS measurement_date, visits_from_obs.care_site_id 
# MAGIC FROM visits_from_obs
# MAGIC
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Find visits with long covid confirmed as part of that visit either by condition data or by observation data. 
# MAGIC -- If using B94.8, only look at visits after March 2020.
# MAGIC -- If Using U09.9, only look at visits after October 2021.
# MAGIC
# MAGIC CREATE OR REPLACE VIEW long_covid_visits_v2 AS ( 
# MAGIC
# MAGIC -- Get long covid visits based on conditions. 
# MAGIC WITH visits_from_cond_v2 AS (
# MAGIC SELECT cond.visit_occurrence_id, cond.person_id, visit.visit_start_date, visit.care_site_id
# MAGIC FROM crisp_jan2022_update.condition_occurrence cond 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC -- WHERE conc.concept_code = 'U09.9' 
# MAGIC WHERE conc.concept_code = 'B94.8' AND 
# MAGIC visit.visit_start_date >= '2020-04-01'
# MAGIC GROUP BY cond.visit_occurrence_id, cond.person_id, visit.visit_start_date, visit.care_site_id
# MAGIC )
# MAGIC
# MAGIC -- Get long covid visits based on observations. 
# MAGIC
# MAGIC , visits_from_obs_v2 AS (
# MAGIC SELECT obs.visit_occurrence_id, obs.person_id, visit.visit_start_date, visit.care_site_id
# MAGIC FROM crisp_jan2022_update.observation AS obs 
# MAGIC LEFT JOIN crisp_jan2022_update.visit_occurrence AS visit ON obs.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC LEFT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC -- WHERE conc.concept_code = 'U09.9' 
# MAGIC WHERE conc.concept_code = 'B94.8' AND 
# MAGIC visit.visit_start_date >= '2020-04-01'
# MAGIC GROUP BY obs.visit_occurrence_id, obs.person_id, visit.visit_start_date, visit.care_site_id
# MAGIC )
# MAGIC
# MAGIC -- Put together all 2 sources of long covid visits. 
# MAGIC SELECT visits_from_cond_v2.visit_occurrence_id, visits_from_cond_v2.person_id, visits_from_cond_v2.visit_start_date, visits_from_cond_v2.care_site_id 
# MAGIC FROM visits_from_cond_v2
# MAGIC UNION
# MAGIC SELECT visits_from_obs_v2.visit_occurrence_id, visits_from_obs_v2.person_id, visits_from_obs_v2.visit_start_date, visits_from_obs_v2.care_site_id 
# MAGIC FROM visits_from_obs_v2
# MAGIC
# MAGIC )

# COMMAND ----------

# Examine the time distribution of visits with the long covid ICD10 code. Is it as expected?
# Time distribution of our samples?
times = spark.table('long_covid_visits_v2').select('visit_start_date')
times = times.withColumn('obs_month', month( col('visit_start_date') ) )
times = times.withColumn('obs_year', year( col('visit_start_date') ) ) 
times = times.groupby(['obs_month', 'obs_year']).count().orderBy('obs_year', 'obs_month')
display(times)


# COMMAND ----------

# Figure out places that were documenting long covid using the ICD10 code. 
# Possibly limit the analysis to just those patients to increase quality of ICD10 code based label. 

# Pull relevant visits
long_cov_care_sites = spark.table('long_covid_visits_v2').select('care_site_id').distinct()
long_cov_care_sites = long_cov_care_sites.withColumn('long_cov_site', lit(1) )
display(long_cov_care_sites)

# Ignore this, turns out there's no real provider_ids populated with visits. 
# # Figure out providers that were documenting long covid using the ICD10 code. 
# # Possibly limit the analysis to just those patients to increase quality of ICD10 code based label. 
# long_cov_provs = spark.table('long_covid_visits').select('provider_id').distinct()
# long_cov_provs = long_cov_provs.withColumn('long_cov_prov', lit(1) )
# display(long_cov_provs)


# COMMAND ----------

# Get cohort of patients that tested positive for covid at some point and were from sites that documented long covid ICD10 codes. 
# tests = spark.table('pos_covid_tests').select('person_id', 'measurement_date')
tests = spark.table('pos_covid_tests_v2').select('person_id', 'measurement_date', 'care_site_id').distinct()
visits = spark.table('pos_covid_visits').select('person_id', 'measurement_date', 'care_site_id').distinct()
both = tests.union(visits)
display(both)

# Filter just to care sites we know are documenting for long covid. 
# filters out about 5k covid tests and 2k patients.
both = both.join(long_cov_care_sites, on = 'care_site_id', how = 'outer')
both = both.drop('care_site_id')

# How many positive covid tests were there? 
print('positive covid tests: ' + str( both.count() ) )

# Get distinct patients, with earliest covid test, and if they were ever seen by a long-covid documenting care site.
both = both.groupBy('person_id').agg(min('measurement_date').alias('init_covid_date'), 
                                       max('long_cov_site').alias('seen_at_long_cov_site'))
# both = both.where(col('seen_at_long_cov_site') == 1)
both = both.where(col('seen_at_long_cov_site') != 0)


display(both)
# Print total number of samples. 
print('total samples: ' + str(both.count()))
print('unique patients: ' + str(both.select('person_id').distinct().count()))

# How many unique patients?
print('Unique patients with positive covid tests: ' + str( both.select('person_id').distinct().count() ) )


# COMMAND ----------

# Among patients who tested positive, and where ICD10 code for long covid was being documented, 
# pull outcome label, based on having or not having a long covid documented visit.  

# Pull patients' first long covid visit. 
long_cov = spark.table('long_covid_visits_v2').select('person_id', 'visit_start_date')
long_cov = long_cov.groupBy('person_id').agg(min('visit_start_date').alias('visit_start_date'))
display(long_cov)

# Print total number of samples. 
print('total samples: ' + str(long_cov.count()))
print('unique patients: ' + str(long_cov.select('person_id').distinct().count()))

long_cov = long_cov.join(both, on = 'person_id', how = 'right')
# display(long_cov)

# Make a label off of having a long covid visit or not. 
long_cov = long_cov.withColumn('label', (col('visit_start_date').isNotNull()).cast('integer') )
# display(long_cov)

# Set that as the observation window end.
long_cov = long_cov.withColumnRenamed('visit_start_date', 'obs_end')

# Look at the distribution of observation window ends relative to initial covid infection. 
long_cov = long_cov.withColumn('days_from_init_to_long_covid', datediff(col('obs_end'), col('init_covid_date')) )
# Remove any patients that had their ICD10 code before they had covid, or who didn't have long covid documented. 
long_cov = long_cov.where( (col('days_from_init_to_long_covid') > 0) | (col('days_from_init_to_long_covid').isNull() ) )
# display(long_cov)
plt.figure()
plt.title('Distribution Before Sampling to Fill NANs')
long_cov.toPandas()['days_from_init_to_long_covid'].hist(bins=20)

# Randomly assign randomly sampled time periods between initial covid infection and observation window end to those without long covid documented. 
long_cov_pd = long_cov.toPandas()
# display(long_cov_pd)
days_to_sample = long_cov_pd['days_from_init_to_long_covid'].dropna()
sampled_days = days_to_sample.sample(n = long_cov_pd['days_from_init_to_long_covid'].isna().sum(), random_state = 1, replace=True)
long_cov_pd.loc[long_cov_pd['days_from_init_to_long_covid'].isna(), 'days_from_init_to_long_covid'] = sampled_days.values
plt.figure()
plt.title('Distribution After Sampling to Fill Nans')
long_cov_pd['days_from_init_to_long_covid'].hist(bins=20)

# Convert back to Pyspark DataFrame. 
long_cov = spark.createDataFrame(long_cov_pd)
# display(long_cov)

# Generate observation window ends for those without long covid, based on randomly sampled data. 
long_cov = long_cov.withColumn('days_from_init_to_long_covid', col('days_from_init_to_long_covid').cast('integer'))
long_cov = long_cov.withColumn('no_lc_obs_end', expr('date_add(init_covid_date, days_from_init_to_long_covid)'))
long_cov = long_cov.withColumn('new_obs_end', when( col('obs_end').isNotNull(), col('obs_end'))
                                              .otherwise( col('no_lc_obs_end')))
display(long_cov)
long_cov = long_cov.drop('obs_end', 'no_lc_obs_end')
long_cov = long_cov.withColumnRenamed('new_obs_end', 'obs_end')

# Set observation window to start a year before long covid (or randomly assigned time for non-long covid patients). 
long_cov = long_cov.withColumn('obs_start', date_sub( col('obs_end'), 365) )
long_cov = long_cov.select('person_id', 'label', 'obs_start', 'obs_end', 'init_covid_date')
long_cov = long_cov.dropna()
long_cov = long_cov.orderBy('person_id')

# display(long_cov)

# Print total number of samples. 
print('total samples: ' + str(long_cov.count()))
print('unique patients: ' + str(long_cov.select('person_id').distinct().count()))

# Ensure that person_id is in int. 
long_cov = long_cov.withColumn('person_id', col('person_id').cast('int'))

# Save off labels as table.
long_cov.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable('identify_long_cov_v2.labels')
display(long_cov)

# COMMAND ----------

# Make balanced version of the labels. 

long_cov = spark.table("identify_long_cov_v2.labels")

# Just undersampling.
undersamp = long_cov.sampleBy("label", fractions={0: 0.00513483, 1: 1}, seed=0)
undersamp.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("identify_long_cov_v2.labels_under")
display(undersamp)

# Just undersampling to 20-80.
undersamp_20 = long_cov.sampleBy("label", fractions={0: 0.02566415, 1: 1}, seed=0)
undersamp_20.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("identify_long_cov_v2.labels_under20")
display(undersamp_20)

# Just oversampling.
just_neg = long_cov.where(col('label') == 0)
just_pos = long_cov.where(col('label') == 1)
just_pos = just_pos.withColumn('n', lit(197))
just_pos = just_pos.withColumn('n', expr('explode(array_repeat(n,int(n)))'))
just_pos = just_pos.drop('n')
oversamp = just_neg.union(just_pos)
oversamp.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("identify_long_cov_v2.labels_over")
display(oversamp)


# Mixed approach. 
mixed = long_cov.sampleBy("label", fractions={0: 0.5, 1: 1}, seed=0)
just_neg = mixed.where(col('label') == 0)
just_pos = mixed.where(col('label') == 1)
just_pos = just_pos.withColumn('n', lit(98))
just_pos = just_pos.withColumn('n', expr('explode(array_repeat(n,int(n)))'))
just_pos = just_pos.drop('n')
mixed = just_neg.union(just_pos)
mixed.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("identify_long_cov_v2.labels_mixed")
display(mixed)

# Exclude controls with Long COVID symptoms post-COVID. 
have_lc_symp = spark.table('pos_cov_test_pred_long_cov_visit_v2.pats_without_lc_icd_with_symptoms')
symp_filt = long_cov.join(have_lc_symp, on = 'person_id', how = 'leftanti' )
symp_filt.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("identify_long_cov_v2.labels_symp_filt")
display(symp_filt)

# Do undersampling.
undersamp_symp_filt = symp_filt.sampleBy("label", fractions={0: 0.005463971573367507, 1: 1}, seed=0)
undersamp_symp_filt.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("identify_long_cov_v2.labels_under_symp_filt")
display(undersamp_symp_filt)

# COMMAND ----------

# What's our class imbalance?

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  return df_counts

val_counts_props(long_cov, 'label')
val_counts_props(undersamp, 'label')
val_counts_props(undersamp_20, 'label')
val_counts_props(oversamp, 'label')
val_counts_props(mixed, 'label')
val_counts_props(symp_filt, 'label')
val_counts_props(undersamp_symp_filt, 'label')

# COMMAND ----------

# Time distribution of our samples?
def time_dist(label_space_str):
  times = spark.table(label_space_str).select('obs_end')
  times = times.withColumn('obs_month', month( col('obs_end') ) )
  times = times.withColumn('obs_year', year( col('obs_end') ) ) 
  times = times.groupby(['obs_month', 'obs_year']).count().orderBy('obs_year', 'obs_month')
  display(times)
  
time_dist('identify_long_cov_v2.labels')  
time_dist('identify_long_cov_v2.labels_under')
time_dist('identify_long_cov_v2.labels_under20')
time_dist('identify_long_cov_v2.labels_over')
time_dist('identify_long_cov_v2.labels_mixed')
time_dist('identify_long_cov_v2.labels_symp_filt')
time_dist('identify_long_cov_v2.labels_under_symp_filt')




# COMMAND ----------

# MAGIC %sql
# MAGIC -- CREATE SCHEMA identify_long_cov_v2
# MAGIC -- DROP TABLE identify_long_cov_v2.labels
# MAGIC

# COMMAND ----------

