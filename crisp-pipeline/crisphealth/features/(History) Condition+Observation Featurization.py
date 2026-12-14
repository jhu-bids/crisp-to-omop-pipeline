# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the condition_occurrence and the observation Table, both of which use ICD10CM vocabularies as their sources.
# MAGIC
# MAGIC Also created custom flags for assorted personal/family histories.
# MAGIC
# MAGIC To run for different label spaces, use Ctrl + Alt + F to replace all of the current schema and label space name being run with the new one. 
# MAGIC
# MAGIC So for example, if the last run used "identify_long_cov", replace all "identify_long_cov" in the document with the new schema string.
# MAGIC Then do the same for the omop vocab and projection of the data.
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
# MAGIC -- Pull Personal and family history features based on ICD10-CM coding.
# MAGIC
# MAGIC -- categories created by Kirby manually using https://www.icd10data.com/ICD10CM/Codes/Z00-Z99/Z77-Z99
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW hist_icd_feat AS (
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
# MAGIC -- Then join that with concept codes, and get relevant concept codes for each history grouping to make binary flags.
# MAGIC
# MAGIC SELECT 
# MAGIC t1.person_id, t1.obs_end,
# MAGIC -- family history of mental/behavioral disorders 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z81')
# MAGIC )) THEN 1 ELSE 0 END) AS ment_behav_fam_hist_flag,
# MAGIC
# MAGIC -- family history of nervous system disease 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z82.0')
# MAGIC )) THEN 1 ELSE 0 END) AS nerv_syste_fam_hist_flag,
# MAGIC
# MAGIC -- family history of stroke 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z82.3')
# MAGIC )) THEN 1 ELSE 0 END) AS stroke_fam_hist_flag,
# MAGIC
# MAGIC -- family history of circulatory system disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z82.4')
# MAGIC )) THEN 1 ELSE 0 END) AS circ_syste_fam_hist_flag,
# MAGIC
# MAGIC -- family history of chronic lower respiratory diseases 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z82.5')
# MAGIC )) THEN 1 ELSE 0 END) AS lower_respir_fam_hist_flag,
# MAGIC
# MAGIC -- family history of musculoskeletal/connective tissue disease 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z82.6')
# MAGIC )) THEN 1 ELSE 0 END) AS musc_skelet_connective_fam_hist_flag,
# MAGIC
# MAGIC -- family history of blood and immune system 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z83.2')
# MAGIC )) THEN 1 ELSE 0 END) AS blood_immune_sys_fam_hist_flag,
# MAGIC
# MAGIC -- family history of diabetes 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z83.3')
# MAGIC )) THEN 1 ELSE 0 END) AS diabetes_fam_hist_flag,
# MAGIC
# MAGIC -- family history of other metabolic diseases 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z83.4')
# MAGIC )) THEN 1 ELSE 0 END) AS other_metab_fam_hist_flag,
# MAGIC
# MAGIC -- family history of other respiratory system diseases 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z83.6')
# MAGIC )) THEN 1 ELSE 0 END) AS resp_system_other_fam_hist_flag,
# MAGIC
# MAGIC -- family history of diseases of digestive system 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z83.7')
# MAGIC )) THEN 1 ELSE 0 END) AS digest_sys_fam_hist_flag,
# MAGIC
# MAGIC -- family history of diseases of skin 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z84.0')
# MAGIC )) THEN 1 ELSE 0 END) AS skin_dis_fam_hist_flag,
# MAGIC
# MAGIC -- family history of diseases of kidney/ureter 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z84.1')
# MAGIC )) THEN 1 ELSE 0 END) AS kidney_dis_fam_hist_flag,
# MAGIC
# MAGIC -- family history of other diseases of the genitourinary system
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z84.2')
# MAGIC )) THEN 1 ELSE 0 END) AS genito_urin_sys_fam_hist_flag,
# MAGIC
# MAGIC -- personal history of malignant neoplasm
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('Z85')
# MAGIC )) THEN 1 ELSE 0 END) AS malig_neoplasm_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of diseases of blood and immune systems
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z86.2')
# MAGIC )) THEN 1 ELSE 0 END) AS blood_immune_sys_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of diseases metabolic/endocrine systems
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z86.3')
# MAGIC )) THEN 1 ELSE 0 END) AS metab_endocr_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of mental/behavioral disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z86.5')
# MAGIC )) THEN 1 ELSE 0 END) AS ment_behav_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of nervous system/sense organs
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z86.6')
# MAGIC )) THEN 1 ELSE 0 END) AS nerv_system_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of circulatory system
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z86.7')
# MAGIC )) THEN 1 ELSE 0 END) AS circ_system_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of respiratory system
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z87.0')
# MAGIC )) THEN 1 ELSE 0 END) AS resp_system_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of digestive system
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z87.1')
# MAGIC )) THEN 1 ELSE 0 END) AS digest_sys_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of skin and subcutaneous tissue
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z87.2')
# MAGIC )) THEN 1 ELSE 0 END) AS skin_sys_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of musculoskeletal system
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z87.3')
# MAGIC )) THEN 1 ELSE 0 END) AS musculoskele_sys_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of genitourinary system
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z87.4')
# MAGIC )) THEN 1 ELSE 0 END) AS genito_urin_sys_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of steroid therapy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('Z92.24')
# MAGIC )) THEN 1 ELSE 0 END) AS steroid_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of immunosuppression therapy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('Z92.25')
# MAGIC )) THEN 1 ELSE 0 END) AS immune_supp_pers_hist_flag,
# MAGIC
# MAGIC -- personal history of radiation therapy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z92.3')
# MAGIC )) THEN 1 ELSE 0 END) AS radiation_pers_hist_flag,
# MAGIC
# MAGIC -- alcohol related disorders.
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F10')
# MAGIC )) THEN 1 ELSE 0 END) AS alcohol_disord_flag,
# MAGIC
# MAGIC -- tobacco use
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z72.0')
# MAGIC )) THEN 1 ELSE 0 END) AS tobacco_use_flag,
# MAGIC
# MAGIC -- Nicotine dependence
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F17')
# MAGIC )) THEN 1 ELSE 0 END) AS nicotine_depen_flag
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# Fill in 0s for patients in the label space missing history data, under the assumption they had none of them. 
feat_with_nans = spark.table('hist_icd_feat')
people_with_labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
feat_with_nans = feat_with_nans.join(people_with_labels, on = ['person_id', 'obs_end'], how = 'right')
feat_without_nans = feat_with_nans.fillna(0)
feat_without_nans = feat_without_nans.orderBy('person_id')
print('number of samples: ' + str(feat_without_nans.count()))

# Find proportion of samples with history category documented
feat_prop = feat_without_nans.drop('person_id', 'obs_end')
feat_prop = feat_prop.select(*[mean(col_name).alias(col_name) for col_name in feat_prop.columns])
display(feat_prop)

# Save off result into table. 
feat_without_nans.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.hist_icd_feat')
display(feat_without_nans)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE identify_long_cov.hist_icd_feat;

# COMMAND ----------

