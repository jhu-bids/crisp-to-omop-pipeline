# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the condition_occurrence and the observation Table, both of which use ICD10CM vocabularies as their sources.
# MAGIC
# MAGIC Also created custom flags for possible risk factors for long covid from literature.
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
# keywords = ['aids', 'hiv', 'acquired immunodeficiency syndrome']
# for keyword in keywords:
#   print(keyword)
#   rel_concepts = cond_test.where(lower(col('concept_name')).contains(keyword))
#   # For inspecting concept names.
#   rel_concepts = rel_concepts.select('concept_name', 'concept_code').distinct()
#   # For getting codes to use. 
# #   rel_concepts = rel_concepts.select('concept_code').distinct()
#   display(rel_concepts)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- Pull custom features based on ICD10-CM coding based on literature searching for long covid/covid severity risk factors.
# MAGIC
# MAGIC -- Includes past  allergies, anxiety, asthma, BPH, celiac disease, CKD, connective tissue disease, Covid, dementia, disabilities, eating disorder, eczema, epilepsy, fibromyalgia, hemiplegia, hepatitis, IBS, immune suppression, MI, migraines, multiple sclerosis, osteoarthritis, PCOS, TIA/CVA, trauma.
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW risk_fact_icd_feat AS (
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
# MAGIC --  allergy encounter
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J30', 'L23' ) OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.0', 'L50.0', 'K52.2', 'T78.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('H01.11', 'H10.45', 'H65.41')
# MAGIC )) THEN 1 ELSE 0 END) AS allergies_flag,
# MAGIC
# MAGIC --  anxiety, not related to drug abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F40', 'F41')
# MAGIC )) THEN 1 ELSE 0 END) AS anxiety_flag,
# MAGIC
# MAGIC --  asthma
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J45')
# MAGIC )) THEN 1 ELSE 0 END) AS asthma_flag,
# MAGIC
# MAGIC --  BPH
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N40')
# MAGIC )) THEN 1 ELSE 0 END) AS BPH_flag,
# MAGIC
# MAGIC --  celiac
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K90.0')
# MAGIC )) THEN 1 ELSE 0 END) AS celiac_flag,
# MAGIC
# MAGIC --  CKD
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N18')
# MAGIC )) THEN 1 ELSE 0 END) AS CKD_flag,
# MAGIC
# MAGIC --  connective tissue disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M35.1', 'M35.8', 'M35.9')
# MAGIC )) THEN 1 ELSE 0 END) AS conn_tiss_dis_flag,
# MAGIC
# MAGIC --  past COVID
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('U07.1', 'B34.2') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('B92.29', 'B97.21', 'J12.81', 'J12.82')
# MAGIC )) THEN 1 ELSE 0 END) AS covid_flag,
# MAGIC
# MAGIC --  dementia and Alzheimer's
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F03', 'F01', 'F02', 'G30') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('G31.0') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('G31.83', 'G31.01')
# MAGIC )) THEN 1 ELSE 0 END) AS dementia_flag,
# MAGIC
# MAGIC --  disabilities (physical)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z73.6')
# MAGIC )) THEN 1 ELSE 0 END) AS disabilities_flag,
# MAGIC
# MAGIC --  eating disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F50')
# MAGIC )) THEN 1 ELSE 0 END) AS eating_disorder_flag,
# MAGIC
# MAGIC --  eczema
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L30.0', 'B00.0', 'L20.9') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('L20.82', 'L20.83', 'L20.84')
# MAGIC )) THEN 1 ELSE 0 END) AS eczema_flag,
# MAGIC
# MAGIC --  epilepsy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G40')
# MAGIC )) THEN 1 ELSE 0 END) AS epilepsy_flag,
# MAGIC
# MAGIC --  fibromyalgia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.7')
# MAGIC )) THEN 1 ELSE 0 END) AS fibromyalgia_flag,
# MAGIC
# MAGIC --  hemiplagia and hemiparesis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G81')
# MAGIC )) THEN 1 ELSE 0 END) AS hemiplagia_flag,
# MAGIC
# MAGIC --  hepatitis C
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('B17.1', 'B18.2', 'B19.2')
# MAGIC )) THEN 1 ELSE 0 END) AS hepatitis_c_flag,
# MAGIC
# MAGIC --  IBS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K58')
# MAGIC )) THEN 1 ELSE 0 END) AS IBS_flag,
# MAGIC
# MAGIC --  immunodeficiency
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D84.9', 'D81.9', 'D82.9', 'D83.9', 'D81.0', 'D82.8', 'D80.9')
# MAGIC )) THEN 1 ELSE 0 END) AS immunodefic_flag,
# MAGIC
# MAGIC --  migraines
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G43')
# MAGIC )) THEN 1 ELSE 0 END) AS migraine_flag,
# MAGIC
# MAGIC --  multiple sclerosis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G35')
# MAGIC )) THEN 1 ELSE 0 END) AS mult_sclero_flag,
# MAGIC
# MAGIC -- myocardial infarction
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I21')
# MAGIC )) THEN 1 ELSE 0 END) AS myocard_infarc_flag,
# MAGIC
# MAGIC --  osteoarthritis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M15', 'M16', 'M17', 'M18', 'M19')
# MAGIC )) THEN 1 ELSE 0 END) AS osteoarthr_flag,
# MAGIC
# MAGIC --  PCOS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E28.2')
# MAGIC )) THEN 1 ELSE 0 END) AS PCOS_flag,
# MAGIC
# MAGIC --  TIA/CVA
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G45')
# MAGIC )) THEN 1 ELSE 0 END) AS TIA_flag,
# MAGIC
# MAGIC --  Trauma/injuries, 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) BETWEEN 'S00' AND 'T35'
# MAGIC )) THEN 1 ELSE 0 END) AS Trauma_flag
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# Fill in 0s for patients in the label space missing custom diagnoses feature data, under the assumption they had none of them. 
feat_with_nans = spark.table('risk_fact_icd_feat')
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
feat_without_nans.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.risk_fact_icd_feat')
display(feat_without_nans)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE identify_long_cov.elix_feat;
# MAGIC -- DROP TABLE identify_long_cov.sdoh_icd_feat;
# MAGIC -- DROP TABLE identify_long_cov.hist_icd_feat;
# MAGIC -- DROP TABLE identify_long_cov.elix_feat;
# MAGIC -- DROP TABLE identify_long_cov.sdoh_icd_feat;
# MAGIC -- DROP TABLE identify_long_cov.hist_icd_feat;
# MAGIC

# COMMAND ----------

