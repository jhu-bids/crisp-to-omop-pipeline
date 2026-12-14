# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the condition_occurrence and the observation Table, both of which use ICD10CM vocabularies as their sources.
# MAGIC
# MAGIC Created custom codes SDOH Z-codes.
# MAGIC
# MAGIC To run for different label spaces, use Ctrl + Alt + F to replace all of the current schema and label space name being run with the new one. 
# MAGIC
# MAGIC So for example, if the last run used "identify_long_cov", replace all "identify_long_cov" in the document with the new schema string.
# MAGIC Then do the same for the omop vocab and projection of the data.
# MAGIC
# MAGIC Also looking at SDOH based off Hopkins provider update at https://www.hopkinsmedicine.org/johns_hopkins_healthcare/providers_physicians/resources_guidelines/provider_communications/2021/PRUP135_ICD10-km.pdf
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 25 Apr 2022
# MAGIC
# MAGIC Runtime: A few minutes when using SQL on full CRISP condition data.
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import os
import matplotlib.pyplot as plt
# import icd
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Schema name for pulling labels from and saving features to. 
schema_name = 'identify_long_cov_v2'
omop_schema_name = 'omop_vocab'
data_schema_name = 'crisp_jan2022_update'

# Manually look for conditions that Charlson/Elixhauser didn't find. 
cond_test = spark.table(data_schema_name + '.condition_occurrence').select( 'person_id', 'condition_source_concept_id')

# Load in relevant concept_ids and concept_codes.
concepts = spark.table(omop_schema_name + '.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')

# Get ICD10CM codes and descriptions.
cond_test = cond_test.join(concepts.withColumnRenamed('concept_id', 'condition_source_concept_id'), on='condition_source_concept_id', how='left')

# Keyword search for ICD10 codes to use for conditions. 
keywords = ['aids', 'hiv', 'acquired immunodeficiency syndrome']
for keyword in keywords:
  print(keyword)
  rel_concepts = cond_test.where(lower(col('concept_name')).contains(keyword))
  # For inspecting concept names.
  rel_concepts = rel_concepts.select('concept_name', 'concept_code').distinct()
  # For getting codes to use. 
#   rel_concepts = rel_concepts.select('concept_code').distinct()
  display(rel_concepts)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Pull SDOH features based on ICD10-CM coding.
# MAGIC
# MAGIC -- Based on provider update document found at https://www.hopkinsmedicine.org/johns_hopkins_healthcare/providers_physicians/resources_guidelines/provider_communications/2021/PRUP135_ICD10-km.pdf
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW sdoh_icd_feat AS (
# MAGIC
# MAGIC -- Get observation window start and end dates (obs_start_date and obs_end_date) with each patient, join it with the condition data, filter that down to just where condition_end_date >= obs_start date and condition_start_date <= obs_end_date. 
# MAGIC WITH filt_cond AS (
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.condition_occurrence AS cond ON cond.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC   WHERE 
# MAGIC   cond.condition_end_date >= label.obs_start AND 
# MAGIC   cond.condition_start_date <= label.obs_end
# MAGIC   
# MAGIC   UNION ALL 
# MAGIC   
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.observation AS obs ON obs.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC   WHERE 
# MAGIC   obs.observation_date >= label.obs_start AND 
# MAGIC   obs.observation_date <= label.obs_end
# MAGIC   
# MAGIC   )
# MAGIC   
# MAGIC -- Then join that with concept codes, and get relevant concept codes for each SDOH grouping to make binary flags.
# MAGIC
# MAGIC SELECT 
# MAGIC t1.person_id, t1.obs_end,
# MAGIC -- problems with education and literacy 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z55')
# MAGIC )) THEN 1 ELSE 0 END) AS edu_lit_sdoh_flag,
# MAGIC
# MAGIC -- problems with employment 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z56')
# MAGIC )) THEN 1 ELSE 0 END) AS employ_sdoh_flag,
# MAGIC
# MAGIC -- problems with occupational risk factors (dust noise, contaminants) 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z57')
# MAGIC )) THEN 1 ELSE 0 END) AS occup_risk_sdoh_flag,
# MAGIC
# MAGIC -- problems with housing and poverty
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z59')
# MAGIC )) THEN 1 ELSE 0 END) AS housing_poverty_sdoh_flag,
# MAGIC
# MAGIC -- problems with social environment (discrimination, exclusion, etc.)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z60')
# MAGIC )) THEN 1 ELSE 0 END) AS social_prob_sdoh_flag,
# MAGIC
# MAGIC -- problems with upbringing
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z62')
# MAGIC )) THEN 1 ELSE 0 END) AS upbringing_sdoh_flag,
# MAGIC
# MAGIC -- problems with family
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z63')
# MAGIC )) THEN 1 ELSE 0 END) AS family_sdoh_flag,
# MAGIC
# MAGIC -- problems with pregnancy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z64')
# MAGIC )) THEN 1 ELSE 0 END) AS pregnancy_sdoh_flag,
# MAGIC
# MAGIC -- problems with war and crime
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z65')
# MAGIC )) THEN 1 ELSE 0 END) AS crime_or_war_sdoh_flag,
# MAGIC
# MAGIC -- problems with medical care access
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z75')
# MAGIC )) THEN 1 ELSE 0 END) AS med_care_access_sdoh_flag
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# Fill in 0s for patients in the label space missing SDOH data, under the assumption they had none of them. 
feat_with_nans = spark.table('sdoh_icd_feat')
people_with_labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
feat_with_nans = feat_with_nans.join(people_with_labels, on = ['person_id', 'obs_end'], how = 'right')
feat_without_nans = feat_with_nans.fillna(0)
feat_without_nans = feat_without_nans.orderBy('person_id')
print('number of samples: ' + str(feat_without_nans.count()))

# Find proportion of samples with SDOH category documented
feat_prop = feat_without_nans.drop('person_id', 'obs_end')
feat_prop = feat_prop.select(*[mean(col_name).alias(col_name) for col_name in feat_prop.columns])
display(feat_prop)

# Save off result into table. 
feat_without_nans.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.sdoh_icd_feat')
display(feat_without_nans)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE identify_long_cov.sdoh_icd_feat;
# MAGIC

# COMMAND ----------

