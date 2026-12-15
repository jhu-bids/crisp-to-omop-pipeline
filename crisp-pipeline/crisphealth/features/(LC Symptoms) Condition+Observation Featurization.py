# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the condition_occurrence and the observation Table, both of which use ICD10CM vocabularies as their sources.
# MAGIC
# MAGIC Looks specifically for LC symptoms. Will be used as both features and potentially as a way to screen out controls that are likely cases. 
# MAGIC
# MAGIC To run for different label spaces, use Ctrl + Alt + F to replace all of the current schema and label space name being run with the new one. 
# MAGIC
# MAGIC So for example, if the last run used "identify_long_cov", replace all "identify_long_cov" in the document with the new schema string.
# MAGIC Then do the same for the omop vocab and projection of the data.
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 7 Sept 2022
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

# COMMAND ----------


# Manually look for conditions 
cond_test = spark.table(data_schema_name + '.condition_occurrence').select( 'person_id', 'condition_source_concept_id')

# Load in relevant concept_ids and concept_codes.
concepts = spark.table(omop_schema_name + '.concept').select('concept_id', 'concept_name', 'vocabulary_id', 'concept_code')

# Load in SNOMED to ICD10CM dictionary. 
snomed_to_icd10cm = spark.table('SNOMED_to_ICD10CM')

lc_symp = concepts.withColumn("PASC_symptoms", 
                             when(col("concept_name") == "Fatigue", 1) #1 = cough, 0 = no cough
                            .when(col("concept_name") == "Chronic fatigue syndrome", 1)
                            .when(col("concept_name") == "Postviral fatigue syndrome", 1)
                            .when(col("concept_name") == "Malaise and fatigue", 1)
                            .when(col("concept_name") == "Cough", 1) #1 = cough, 0 = no cough
                            .when(col("concept_name") == "Chronic cough", 1)
                            .when(col("concept_name") == "Persistent cough", 1)
                            .when(col("concept_name") == "Cough headache syndrome", 1)
                            .when(col("concept_name") == "Dry cough", 1)
                            .when(col("concept_name") == "Dyspnea", 1)
                            .when(col("concept_name") == "Loss of sense of smell", 1)
                            .when(col("concept_name") == "Headache", 1)
                            .when(col("concept_name") == "Tension-type Headache", 1)
                            .when(col("concept_name") == "Headache disorder", 1)
                            .when(col("concept_name") == "Insomnia", 1)
                            .when(col("concept_name") == "Memory impairment", 1)
                            .when(col("concept_name") == "Disorder of brain", 1)
                            .otherwise(0)
                            )
lc_symp = lc_symp.where(col('PASC_symptoms') == 1)
lc_symp = lc_symp.where(col('vocabulary_id') == 'SNOMED')
lc_symp = lc_symp.join(snomed_to_icd10cm.withColumnRenamed('concept_id_1', 'concept_id'), on = 'concept_id', how = 'inner')
lc_symp = lc_symp.drop('concept_name', 'concept_code', 'vocabulary_id')

# Get ICD10CM codes and descriptions.
lc_symp = lc_symp.join(concepts.withColumnRenamed('concept_id', 'concept_id_2'), on='concept_id_2', how='inner')

display(lc_symp.select('concept_name', 'concept_code', 'vocabulary_id'))


# Keyword search for ICD10 codes to use for conditions. 
keywords = []
for keyword in keywords:
  print(keyword)
  rel_concepts = cond_test.where(lower(col('concept_name')).contains(keyword))
  # For inspecting concept names.
  rel_concepts = rel_concepts.select('concept_name', 'concept_code').distinct()
  # For getting codes to use. 
#   rel_concepts = rel_concepts.select('concept_code').distinct()
  display(rel_concepts)

# COMMAND ----------

# Verify there really is no cough data. 
cond = spark.table(data_schema_name + '.condition_occurrence').select( 'person_id', 'condition_concept_id')
# cough = cond.join(concepts.withColumnRenamed('concept_id', 'condition_source_concept_id'), on='condition_source_concept_id', how = 'left')
cough = cond.join(concepts.withColumnRenamed('concept_id', 'condition_concept_id'), on='condition_concept_id', how = 'left')

# cough = cough.where(col('concept_name').contains('Cough'))
cough = cough.where(col('concept_name').contains('cough'))

cough = cough.select('concept_name', 'vocabulary_id', 'concept_code').distinct()

display(cough)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Pulls LC symptoms as feature. 
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW symptoms_feat AS (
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
# MAGIC -- Then join that with concept codes, and get relevant concept codes for each condition to make binary flags.
# MAGIC
# MAGIC SELECT 
# MAGIC t1.person_id, t1.obs_end,
# MAGIC
# MAGIC -- anhedonia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R45.84') 
# MAGIC )) THEN 1 ELSE 0 END) AS anhedonia_flag,
# MAGIC
# MAGIC -- anosmia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R43.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS anosmia_flag,
# MAGIC
# MAGIC -- acid reflux
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K21') 
# MAGIC )) THEN 1 ELSE 0 END) AS acid_reflux_flag,
# MAGIC
# MAGIC -- anxiety
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F40', 'F41') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('F43.22')
# MAGIC )) THEN 1 ELSE 0 END) AS anxiety_symp_flag,
# MAGIC
# MAGIC -- appetite loss/anorexia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R63.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS appetite_loss_flag,
# MAGIC
# MAGIC -- arrhythmias
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I45.6', 'I45.9', 'R00.0', 'R00.1', 'R00.8', 'T82.1', 'Z45.0', 'Z95.0') OR 
# MAGIC t1.concept_code BETWEEN 'I44.1' AND 'I44.3' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('147.', '148.', '149.')
# MAGIC )) THEN 1 ELSE 0 END) AS arrhythmia_flag,
# MAGIC
# MAGIC -- asthenia/weakness
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R53.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS weakness_flag,
# MAGIC
# MAGIC -- bloating
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R14.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS bloating_flag,
# MAGIC
# MAGIC -- bowel incontinence
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R15') 
# MAGIC )) THEN 1 ELSE 0 END) AS bowel_incontinence_flag,
# MAGIC
# MAGIC -- bulging varicose veins
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I83', 'I86') 
# MAGIC )) THEN 1 ELSE 0 END) AS varicose_vein_flag,
# MAGIC
# MAGIC -- chest pain 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R07') 
# MAGIC )) THEN 1 ELSE 0 END) AS chest_pain_flag,
# MAGIC
# MAGIC -- chills
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R68.83') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R50.9')
# MAGIC )) THEN 1 ELSE 0 END) AS chills_flag,
# MAGIC
# MAGIC -- constipation
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K59.0', 'R15.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS constipation_flag,
# MAGIC
# MAGIC -- cough
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R05') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('G44.83')
# MAGIC )) THEN 1 ELSE 0 END) AS cough_flag,
# MAGIC
# MAGIC -- depression
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code, 1, 5) IN ('F20.4', 'F34.1', 'F41.2', 'F43.2') OR 
# MAGIC SUBSTRING(t1.concept_code, 1, 3) IN ('F32', 'F33') OR 
# MAGIC t1.concept_code BETWEEN 'F31.3' AND 'F31.5' 
# MAGIC )) THEN 1 ELSE 0 END) AS depression_flag,
# MAGIC
# MAGIC -- dermatographia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L50.3') 
# MAGIC )) THEN 1 ELSE 0 END) AS dermatographia_flag,
# MAGIC
# MAGIC -- diarrhea
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K59.1', 'R19.7', 'K58.0', 'R11.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS diarrhea_flag,
# MAGIC
# MAGIC -- dizziness/vertigo
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R42') 
# MAGIC )) THEN 1 ELSE 0 END) AS vertigo_flag,
# MAGIC
# MAGIC -- dry eye
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('H16.2') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('H04.12')
# MAGIC )) THEN 1 ELSE 0 END) AS dry_eye_flag,
# MAGIC
# MAGIC -- dry mouth
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R68.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS dry_mouth_flag,
# MAGIC
# MAGIC -- dysphagia (difficulty swallowing)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R13.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS dysphagia_flag,
# MAGIC
# MAGIC -- dyspnea
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R06.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS dyspnea_flag,
# MAGIC
# MAGIC -- ejaculation difficulty
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('N53.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS ejac_diffic_flag,
# MAGIC
# MAGIC -- fainting/syncope/collapse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R55') 
# MAGIC )) THEN 1 ELSE 0 END) AS syncope_flag,
# MAGIC
# MAGIC -- fever
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R50') 
# MAGIC )) THEN 1 ELSE 0 END) AS fever_flag,
# MAGIC
# MAGIC -- gastritis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K29') 
# MAGIC )) THEN 1 ELSE 0 END) AS gastritis_flag,
# MAGIC
# MAGIC -- general pains
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R52') 
# MAGIC )) THEN 1 ELSE 0 END) AS general_pain_flag,
# MAGIC
# MAGIC -- hair loss
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('L65') 
# MAGIC )) THEN 1 ELSE 0 END) AS hair_loss_flag,
# MAGIC
# MAGIC --  headache
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G43', 'G44', 'R51')
# MAGIC )) THEN 1 ELSE 0 END) AS headache_flag,
# MAGIC
# MAGIC -- hemoptysis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R04.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS hemoptysis_flag,
# MAGIC
# MAGIC -- -- hot flashes, couldn't find specific relevant ICD code.
# MAGIC -- MAX(CASE WHEN ((
# MAGIC -- SUBSTRING(t1.concept_code,1,3) IN ('') 
# MAGIC -- )) THEN 1 ELSE 0 END) AS ,
# MAGIC
# MAGIC -- insomnia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G47') 
# MAGIC )) THEN 1 ELSE 0 END) AS insomnia_flag,
# MAGIC
# MAGIC -- indigestion/dyspepsia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K30') 
# MAGIC )) THEN 1 ELSE 0 END) AS indigestion_flag,
# MAGIC
# MAGIC -- joint pain
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M25.5') 
# MAGIC )) THEN 1 ELSE 0 END) AS joint_pain_flag,
# MAGIC
# MAGIC -- limb pain
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.6') 
# MAGIC )) THEN 1 ELSE 0 END) AS limb_pain_flag,
# MAGIC
# MAGIC -- low temperature
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R68.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS low_temp_flag,
# MAGIC
# MAGIC -- malaise/fatigue
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R53') 
# MAGIC )) THEN 1 ELSE 0 END) AS fatigue_flag,
# MAGIC
# MAGIC -- menorrhagia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('N92.2', 'N92.4', 'N92.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS menorrhagia_flag,
# MAGIC
# MAGIC -- menstrual issues
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N94') 
# MAGIC )) THEN 1 ELSE 0 END) AS menstrual_issues_flag,
# MAGIC
# MAGIC -- mouth ulcer
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K12.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS mouth_ulcer_flag,
# MAGIC
# MAGIC -- muscle spasms
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('M62.83') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R25.2')
# MAGIC )) THEN 1 ELSE 0 END) AS muscle_spasm_flag,
# MAGIC
# MAGIC -- myalgia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS myalgia_flag,
# MAGIC
# MAGIC -- nasal congestion
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R09.81') 
# MAGIC )) THEN 1 ELSE 0 END) AS nasal_congest_flag,
# MAGIC
# MAGIC -- nausea/vomiting
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R11') 
# MAGIC )) THEN 1 ELSE 0 END) AS nausea_vomit_flag,
# MAGIC
# MAGIC -- other brain disorder
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G93') 
# MAGIC )) THEN 1 ELSE 0 END) AS other_brain_disord_flag,
# MAGIC
# MAGIC -- paresthesia (pins and needles)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R20.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS paresthesia_flag,
# MAGIC
# MAGIC -- petechia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R23.3') 
# MAGIC )) THEN 1 ELSE 0 END) AS petechia_flag,
# MAGIC
# MAGIC -- phlegm/sputum
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R09.3') 
# MAGIC )) THEN 1 ELSE 0 END) AS sputum_flag,
# MAGIC
# MAGIC -- polyuria
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R35') 
# MAGIC )) THEN 1 ELSE 0 END) AS polyuria_flag,
# MAGIC
# MAGIC -- rash
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R21') 
# MAGIC )) THEN 1 ELSE 0 END) AS rash_flag,
# MAGIC
# MAGIC -- reduced libido
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R68.82') 
# MAGIC )) THEN 1 ELSE 0 END) AS reduce_libido_flag,
# MAGIC
# MAGIC -- red eye
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('H10') 
# MAGIC )) THEN 1 ELSE 0 END) AS red_eye_flag,
# MAGIC
# MAGIC -- sneezing
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R06.7') 
# MAGIC )) THEN 1 ELSE 0 END) AS sneezing_flag,
# MAGIC
# MAGIC -- sweats
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R61') 
# MAGIC )) THEN 1 ELSE 0 END) AS sweating_flag,
# MAGIC
# MAGIC -- tinnitus
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('H93.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS tinnitus_flag
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# Fill in 0s for patients in the label space missing condition data, under the assumption they had none of them. 
feat_with_nans = spark.table('symptoms_feat')
people_with_labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
feat_with_nans = feat_with_nans.join(people_with_labels, on = ['person_id', 'obs_end'], how = 'right')
feat_without_nans = feat_with_nans.fillna(0)
feat_without_nans = feat_without_nans.orderBy('person_id')
print('number of samples: ' + str(feat_without_nans.count()))

# Find proportion of samples with Elixhauser category documented
feat_prop = feat_without_nans.drop('person_id', 'obs_end')
feat_prop = feat_prop.select(*[mean(col_name).alias(col_name) for col_name in feat_prop.columns])
display(feat_prop)

# Save off result into table. 
feat_without_nans.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.symptoms_feat')
display(feat_without_nans)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE identify_long_cov_v2.symptoms_feat;
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit_v2.symptoms_feat;
# MAGIC -- DROP TABLE identify_long_cov_v2.symptoms_feat;
# MAGIC

# COMMAND ----------

