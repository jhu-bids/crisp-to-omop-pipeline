# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features out of the condition_occurrence and the observation Table, both of which use ICD10CM vocabularies as their sources.
# MAGIC
# MAGIC
# MAGIC
# MAGIC To run for different label spaces, use Ctrl + Alt + F to replace all of the current schema and label space name being run with the new one. 
# MAGIC
# MAGIC So for example, if the last run used "identify_long_cov", replace all "identify_long_cov" in the document with the new schema string.
# MAGIC Then do the same for the omop vocab and projection of the data.
# MAGIC  
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 2 Sept 2022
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


# COMMAND ----------

# MAGIC %sql
# MAGIC -- Just outpatient visits.
# MAGIC
# MAGIC -- Based on SQL Query version of Charlson comorbidity indices from Chris. 
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW visit_sev_outpat_feat AS (
# MAGIC
# MAGIC -- Get observation window start and end dates (obs_start_date and obs_end_date) with each patient, join it with the condition data, filter that down to just where condition_end_date >= obs_start date and condition_start_date <= obs_end_date. 
# MAGIC WITH filt_cond AS (
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.condition_occurrence AS cond ON cond.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC   -- Tack on visit types. 
# MAGIC   RIGHT JOIN crisp_jan2022_update.visit_occurrence AS visit on cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC   WHERE 
# MAGIC   cond.condition_end_date >= label.obs_start AND 
# MAGIC   cond.condition_start_date <= label.obs_end AND
# MAGIC   SUBSTRING(visit.visit_source_value, 1, 10) = 'Outpatient'
# MAGIC   
# MAGIC   UNION ALL 
# MAGIC   
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.observation AS obs ON obs.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC   -- Tack on visit types. 
# MAGIC   RIGHT JOIN crisp_jan2022_update.visit_occurrence AS visit on obs.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC   WHERE 
# MAGIC   obs.observation_date >= label.obs_start AND 
# MAGIC   obs.observation_date <= label.obs_end AND
# MAGIC   SUBSTRING(visit.visit_source_value, 1, 10) = 'Outpatient'
# MAGIC   
# MAGIC   )
# MAGIC   
# MAGIC -- Then join that with concept codes, and get relevant concept codes for each condition to make binary flags.
# MAGIC
# MAGIC SELECT 
# MAGIC t1.person_id, t1.obs_end,
# MAGIC -- congestive heart failure. 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('I09.81') OR 
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I50')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_cong_heart_fail_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I09.9', 'I11.0', 'I13.0', 'I13.2', 'I25.5', 'I42.0', 'I42.9', 'P29.0') OR 
# MAGIC t1.concept_code BETWEEN 'I42.5' AND 'I42.9' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('I43.', 'I50.')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_cong_heart_fail_quan_flag,
# MAGIC
# MAGIC -- cardiac arrhythmia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I45.6', 'I45.9', 'R00.0', 'R00.1', 'R00.8', 'T82.1', 'Z45.0', 'Z95.0') OR 
# MAGIC t1.concept_code BETWEEN 'I44.1' AND 'I44.3' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('147.', '148.', '149.')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_card_arrhy_quan_flag,
# MAGIC
# MAGIC -- valvular disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('A52.0', 'I09.1', 'I09.8') OR 
# MAGIC t1.concept_code BETWEEN 'I05' AND 'I08.99' OR 
# MAGIC t1.concept_code BETWEEN 'I34' AND 'I39.99' OR 
# MAGIC t1.concept_code BETWEEN 'Q23.0' AND 'Q23.39' OR 
# MAGIC t1.concept_code BETWEEN 'Z95.2' AND 'Z95.4' 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_valve_dis_quan_flag,
# MAGIC
# MAGIC -- pulmonary circulatory disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I28.0', 'I28.8', 'I28.9') OR 
# MAGIC t1.concept_code BETWEEN 'I26' AND 'I27.9'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_pulm_circ_disord_quan_flag,
# MAGIC
# MAGIC -- peripheral vascular disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I70', 'I71') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I73.1', 'I73.8', 'I73.9', 'I77.1', 'I79.0', 'I79.2', 'K55.1', 'K55.8', 'K55.9', 'Z95.8', 'Z95.9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_periph_vasc_dis_quan_flag,
# MAGIC
# MAGIC -- Hypertension, uncomplicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I10') 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hyperten_uncomp_quan_flag,
# MAGIC
# MAGIC -- Hypertension, complicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I11', 'I12', 'I13', 'I15') 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hyperten_comp_quan_flag,
# MAGIC
# MAGIC -- hypertension, via AHRQ
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I10') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('O10.0', 'O10.9', 'I11.9', 'I15.2', 'I15.8', 'I15.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I11.0', 'I13.0', 'I13.2', 'I12.9', 'I15.0', 'I15.1', 'I12.0', 'I16.0', 'I16.1', 'I16.9', 'I67.4', 'O10.1', 'O10.2', 'O10.3', 'O10.4', 'O11.1', 'O11.2', 'O11.3', 'O11.4', 'O11.5', 'O11.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('I13.10', 'I13.11')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hypertension_ahrq_flag,
# MAGIC
# MAGIC -- Paralysis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('G04.1', 'G11.4', 'G80.1', 'G80.2', 'G83.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('G81.', 'G82.') OR 
# MAGIC t1.concept_code BETWEEN 'G83.0' AND 'G83.4' 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_paralysis_quan_flag,
# MAGIC
# MAGIC -- Other Neurological Disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G10', 'G11', 'G12', 'G20', 'G30', 'G35') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E75.0', 'E75.1', 'E75.4', 'F84.2', 'G13.2', 'G13.8', 'G21.4', 'G24.0', 'G24.2', 'G24.8', 'G25.4', 'G25.5', 'G31.1', 'G31.2', 'G31.8', 'G31.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('E75.23', 'E75.25', 'E75.29', 'G25.81', 'G31.01', 'G31.09', 'G32.81')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_other_neuro_quan_flag,
# MAGIC
# MAGIC -- Chronic pulmonary disease
# MAGIC MAX(
# MAGIC CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('J68.4') OR 
# MAGIC t1.concept_code BETWEEN 'J40' AND 'J47.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'J60' AND 'J67.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_chronic_pulm_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I27.8', 'I27.9', 'J68.4', 'J70.1', 'J70.3') OR 
# MAGIC t1.concept_code BETWEEN 'J40' AND 'J47.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'J60' AND 'J67.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_chronic_pulm_dis_quan_flag,
# MAGIC
# MAGIC -- Diabetes, uncomplicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('O24') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E08.0', 'E08.1', 'E08.9', 'E09.0', 'E09.1', 'E09.9', 'E10.1', 'E10.9', 'E11.0', 'E11.9', 'E13.0', 'E13.1', 'E13.9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_diab_uncomp_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E10.0', 'E10.1', 'E10.9', 'E11.0', 'E11.1', 'E11.9', 'E12.0', 'E12.1', 'E12.9', 'E13.0', 'E13.1', 'E13.9', 'E14.0', 'E14.1', 'E14.9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_diab_uncomp_quan_flag,
# MAGIC
# MAGIC -- diabetes, complicated
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'E10.2' AND 'E10.8' OR 
# MAGIC t1.concept_code BETWEEN 'E11.2' AND 'E11.8' OR 
# MAGIC t1.concept_code BETWEEN 'E12.2' AND 'E12.8' OR 
# MAGIC t1.concept_code BETWEEN 'E13.2' AND 'E13.8' OR 
# MAGIC t1.concept_code BETWEEN 'E14.2' AND 'E14.8' 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_diab_comp_quan_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E08.2', 'E08.3', 'E08.4', 'E08.5', 'E08.6', 'E08.8', 'E09.2', 'E09.3', 'E09.4', 'E09.5', 'E09.6', 'E09.8', 'E10.2', 'E10.3', 'E10.4', 'E10.5', 'E10.6', 'E10.7', 'E10.8', 'E11.2', 'E11.3', 'E11.4', 'E11.5', 'E11.6', 'E11.8', 'E13.2', 'E13.3', 'E13.4', 'E13.5', 'E13.6', 'E13.8', 'P70.2')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_diab_comp_ahrq_flag,
# MAGIC
# MAGIC -- Hyperthyroidism, AHRQ and QUAN agree.
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E89.0') OR 
# MAGIC t1.concept_code BETWEEN 'E00' AND 'E03.99'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hyperthyr_flag,
# MAGIC
# MAGIC -- Renal failure
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N18', 'N19') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I12.0', 'I13.1', 'N25.0', 'Z49.0', 'Z49.1', 'Z49.2', 'Z94.0', 'Z99.2')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_renal_fail_quan_flag,
# MAGIC
# MAGIC -- Liver disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B18', 'K73', 'K74') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K70.0', 'K70.1', 'K70.2', 'K70.3', 'K70.4', 'K70.9', 'K71.3', 'K71.4', 'K71.5', 'K71.7', 'K72.1', 'K72.9', 'K75.4', 'K76.0', 'K76.6', 'K76.9', 'Z94.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('K75.81', 'K76.89')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_liver_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B18', 'I85', 'K70') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I86.4', 'I98.2', 'K71.1', 'K71.7', 'K76.0', 'Z94.4') OR 
# MAGIC t1.concept_code BETWEEN 'K71.3' AND 'K71.5' OR 
# MAGIC t1.concept_code BETWEEN 'K72.' AND 'K74.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'K76.2' AND 'K76.9' 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_liver_dis_quan_flag,
# MAGIC
# MAGIC -- Peptic ulcer disease, excluding bleeding
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K25.7', 'K25.9', 'K26.7', 'K26.9', 'K27.7', 'K27.9', 'K28.7', 'K28.9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_peptic_ulcer_quan_flag,
# MAGIC
# MAGIC -- HIV/AIDS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B20', 'B21', 'B22', 'B23', 'B24', 'Z21')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hiv_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'B20.' AND 'B22.ZZZZ' OR
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('B24.')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hiv_quan_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code IN ('O98.73', 'O98.713', 'B97.35', 'O98.712', 'O98.719', 'O98.72', 'O98.711', 'O98.71')  
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hiv_manual_flag,
# MAGIC
# MAGIC -- Lymphoma
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('C86.0', 'C86.1', 'C86.2', 'C86.3', 'C86.4', 'C86.5', 'C86.6', 'C90.0', 'C90.1', 'C90.2', 'C90.3', 'C96.0', 'C96.2', 'C96.4', 'C96.9', 'C96.A', 'C96.Z') OR 
# MAGIC t1.concept_code BETWEEN 'C81' AND 'C85.99' OR 
# MAGIC t1.concept_code BETWEEN 'C88' AND 'C88.99' OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('D47.Z9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_lymphoma_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('C88.', 'C96.') OR 
# MAGIC t1.concept_code BETWEEN 'C81' AND 'C85.99' OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('C90.0', 'C90.2')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_lymphoma_quan_flag,
# MAGIC
# MAGIC -- metastatic cancer
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('C77', 'C78', 'C79', 'CB0', 'CB1', 'CB8', 'C80') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R18.0')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_metast_cancer_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'C77.' AND 'C80.99'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_metast_cancer_quan_flag,      
# MAGIC
# MAGIC -- Solid tumor without metastasis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('C43', 'C97') OR 
# MAGIC t1.concept_code BETWEEN 'C00' AND 'C26.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C30' AND 'C34.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C37' AND 'C41.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C45' AND 'C58.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C60' AND 'C76.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_tumor_no_metas_quan_flag,                
# MAGIC
# MAGIC -- rheumatoid arthritis/collagen vascular diseases
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M05', 'M06', 'M08', 'M32', 'M33', 'M34', 'M35', 'M36', 'M45', 'M46', 'M48', 'M49') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L90.0', 'L94.0', 'L94.1', 'L94.3', 'M12.0')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_rheum_collag_vasc_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M05', 'M06', 'M08', 'M30', 'M45' ) OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L94.0', 'L94.1', 'L94.3', 'M12.0', 'M12.3', 'M46.1', 'M46.8', 'M46.9') OR 
# MAGIC t1.concept_code BETWEEN 'M31.0' AND 'M31.3' OR
# MAGIC t1.concept_code BETWEEN 'M32.0' AND 'M35.99' 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_rheum_collag_vasc_dis_quan_flag,
# MAGIC
# MAGIC -- coagulopathy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.1', 'D69.3', 'D69.4', 'D69.5', 'D69.6') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('D75.82', 'O99.11', 'O99.12', 'O99.13') OR 
# MAGIC t1.concept_code BETWEEN 'D65' AND 'D68.99'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_coagulopath_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.1') OR 
# MAGIC t1.concept_code BETWEEN 'D65' AND 'D68.99' OR 
# MAGIC t1.concept_code BETWEEN 'D69.3' AND '69.6'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_coagulopath_quan_flag,
# MAGIC
# MAGIC -- obesity
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('E66')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_obesity_quan_flag,
# MAGIC
# MAGIC -- weight loss
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R63.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R64') OR 
# MAGIC t1.concept_code BETWEEN 'E40' AND 'E46.99'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_weight_loss_quan_flag,
# MAGIC
# MAGIC -- Fluid and electrolyte disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E86.0', 'E86.1', 'E86.9', 'E87.0', 'E87.1', 'E87.2', 'E87.3', 'E87.4', 'E87.5', 'E87.6', 'E87.8') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('E87.70', 'E87.71', 'E87.79')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_fluid_electrol_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('E86', 'E87') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('E22.2')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_fluid_electrol_dis_quan_flag,
# MAGIC
# MAGIC -- blood loss anemia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.0') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('O90.81', 'O99.01', 'O99.02', 'O99.03')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_blood_loss_anemia_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_blood_loss_anemia_quan_flag,
# MAGIC
# MAGIC -- deficiency anemia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('D51', 'D52', 'D53', 'D63') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.1', 'D50.8', 'D50.9', 'D64.9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_def_anemia_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.8', 'D50.9') OR
# MAGIC t1.concept_code BETWEEN 'D51.0' AND 'D53.99'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_def_anemia_quan_flag,
# MAGIC
# MAGIC -- alcohol abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F10')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_alc_abuse_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F10', 'E52', 'T51') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('G62.1', 'I42.6', 'K29.2', 'K70.0', 'K70.3', 'K70.9', 'Z50.2', 'Z71.4', 'Z72.1')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_alc_abuse_quan_flag,
# MAGIC
# MAGIC -- drug abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F11', 'F12', 'F13', 'F14', 'F15', 'F16', 'F18', 'F19', 'F55') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('O99.32')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_drug_abuse_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'F11.0' AND 'F16.99' OR
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F18', 'F19') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z71.5', 'Z72.2')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_drug_abuse_quan_flag,
# MAGIC
# MAGIC -- psychoses
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'F22.0' AND 'F25.99' OR
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F20', 'F28', 'F29') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('F30.2', 'F31.2', 'F31.5') 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_psychos_quan_flag,
# MAGIC
# MAGIC -- depression
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F32', 'F33') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('F34.1') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('F43.21')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_depress_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code, 1, 5) IN ('F20.4', 'F34.1', 'F41.2', 'F43.2') OR 
# MAGIC SUBSTRING(t1.concept_code, 1, 3) IN ('F32', 'F33') OR 
# MAGIC t1.concept_code BETWEEN 'F31.3' AND 'F31.5' 
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_depress_quan_flag,
# MAGIC
# MAGIC -- allergies
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J30', 'L23' ) OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.0', 'L50.0', 'K52.2', 'T78.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('H01.11', 'H10.45', 'H65.41')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_allergies_flag,
# MAGIC
# MAGIC --  anxiety, not related to drug abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F40', 'F41')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_anxiety_flag,
# MAGIC
# MAGIC --  asthma
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J45')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_asthma_flag,
# MAGIC
# MAGIC --  BPH
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N40')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_BPH_flag,
# MAGIC
# MAGIC --  celiac
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K90.0')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_celiac_flag,
# MAGIC
# MAGIC --  CKD
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N18')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_CKD_flag,
# MAGIC
# MAGIC --  connective tissue disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M35.1', 'M35.8', 'M35.9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_conn_tiss_dis_flag,
# MAGIC
# MAGIC --  past COVID
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('U07.1', 'B34.2') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('B92.29', 'B97.21', 'J12.81', 'J12.82')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_covid_flag,
# MAGIC
# MAGIC --  dementia and Alzheimer's
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F03', 'F01', 'F02', 'G30') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('G31.0') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('G31.83', 'G31.01')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_dementia_flag,
# MAGIC
# MAGIC --  disabilities (physical)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z73.6')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_disabilities_flag,
# MAGIC
# MAGIC --  eating disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F50')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_eating_disorder_flag,
# MAGIC
# MAGIC --  eczema
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L30.0', 'B00.0', 'L20.9') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('L20.82', 'L20.83', 'L20.84')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_eczema_flag,
# MAGIC
# MAGIC --  epilepsy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G40')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_epilepsy_flag,
# MAGIC
# MAGIC --  fibromyalgia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.7')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_fibromyalgia_flag,
# MAGIC
# MAGIC --  hemiplagia and hemiparesis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G81')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hemiplagia_flag,
# MAGIC
# MAGIC --  hepatitis C
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('B17.1', 'B18.2', 'B19.2')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_hepatitis_c_flag,
# MAGIC
# MAGIC --  IBS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K58')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_IBS_flag,
# MAGIC
# MAGIC --  immunodeficiency
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D84.9', 'D81.9', 'D82.9', 'D83.9', 'D81.0', 'D82.8', 'D80.9')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_immunodefic_flag,
# MAGIC
# MAGIC --  migraines
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G43')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_migraine_flag,
# MAGIC
# MAGIC --  multiple sclerosis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G35')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_mult_sclero_flag,
# MAGIC
# MAGIC -- myocardial infarction
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I21')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_myocard_infarc_flag,
# MAGIC
# MAGIC --  osteoarthritis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M15', 'M16', 'M17', 'M18', 'M19')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_osteoarthr_flag,
# MAGIC
# MAGIC --  PCOS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E28.2')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_PCOS_flag,
# MAGIC
# MAGIC --  TIA/CVA
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G45')
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_TIA_flag,
# MAGIC
# MAGIC --  Trauma/injuries, 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) BETWEEN 'S00' AND 'T35'
# MAGIC )) THEN 1 ELSE 0 END) AS outpat_Trauma_flag
# MAGIC
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Just ED visits.
# MAGIC
# MAGIC -- Based on SQL Query version of Charlson comorbidity indices from Chris. 
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW visit_sev_ed_feat AS (
# MAGIC
# MAGIC -- Get observation window start and end dates (obs_start_date and obs_end_date) with each patient, join it with the condition data, filter that down to just where condition_end_date >= obs_start date and condition_start_date <= obs_end_date. 
# MAGIC WITH filt_cond AS (
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.condition_occurrence AS cond ON cond.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC   -- Tack on visit types. 
# MAGIC   RIGHT JOIN crisp_jan2022_update.visit_occurrence AS visit on cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC   WHERE 
# MAGIC   cond.condition_end_date >= label.obs_start AND 
# MAGIC   cond.condition_start_date <= label.obs_end AND
# MAGIC   RIGHT(visit.visit_source_value, 2) = 'ED'
# MAGIC   
# MAGIC   UNION ALL 
# MAGIC   
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.observation AS obs ON obs.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC   -- Tack on visit types. 
# MAGIC   RIGHT JOIN crisp_jan2022_update.visit_occurrence AS visit on obs.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC   WHERE 
# MAGIC   obs.observation_date >= label.obs_start AND 
# MAGIC   obs.observation_date <= label.obs_end AND
# MAGIC   RIGHT(visit.visit_source_value, 2) = 'ED'
# MAGIC   
# MAGIC   )
# MAGIC   
# MAGIC -- Then join that with concept codes, and get relevant concept codes for each condition to make binary flags.
# MAGIC
# MAGIC SELECT 
# MAGIC t1.person_id, t1.obs_end,
# MAGIC -- congestive heart failure. 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('I09.81') OR 
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I50')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_cong_heart_fail_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I09.9', 'I11.0', 'I13.0', 'I13.2', 'I25.5', 'I42.0', 'I42.9', 'P29.0') OR 
# MAGIC t1.concept_code BETWEEN 'I42.5' AND 'I42.9' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('I43.', 'I50.')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_cong_heart_fail_quan_flag,
# MAGIC
# MAGIC -- cardiac arrhythmia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I45.6', 'I45.9', 'R00.0', 'R00.1', 'R00.8', 'T82.1', 'Z45.0', 'Z95.0') OR 
# MAGIC t1.concept_code BETWEEN 'I44.1' AND 'I44.3' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('147.', '148.', '149.')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_card_arrhy_quan_flag,
# MAGIC
# MAGIC -- valvular disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('A52.0', 'I09.1', 'I09.8') OR 
# MAGIC t1.concept_code BETWEEN 'I05' AND 'I08.99' OR 
# MAGIC t1.concept_code BETWEEN 'I34' AND 'I39.99' OR 
# MAGIC t1.concept_code BETWEEN 'Q23.0' AND 'Q23.39' OR 
# MAGIC t1.concept_code BETWEEN 'Z95.2' AND 'Z95.4' 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_valve_dis_quan_flag,
# MAGIC
# MAGIC -- pulmonary circulatory disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I28.0', 'I28.8', 'I28.9') OR 
# MAGIC t1.concept_code BETWEEN 'I26' AND 'I27.9'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_pulm_circ_disord_quan_flag,
# MAGIC
# MAGIC -- peripheral vascular disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I70', 'I71') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I73.1', 'I73.8', 'I73.9', 'I77.1', 'I79.0', 'I79.2', 'K55.1', 'K55.8', 'K55.9', 'Z95.8', 'Z95.9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_periph_vasc_dis_quan_flag,
# MAGIC
# MAGIC -- Hypertension, uncomplicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I10') 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hyperten_uncomp_quan_flag,
# MAGIC
# MAGIC -- Hypertension, complicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I11', 'I12', 'I13', 'I15') 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hyperten_comp_quan_flag,
# MAGIC
# MAGIC -- hypertension, via AHRQ
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I10') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('O10.0', 'O10.9', 'I11.9', 'I15.2', 'I15.8', 'I15.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I11.0', 'I13.0', 'I13.2', 'I12.9', 'I15.0', 'I15.1', 'I12.0', 'I16.0', 'I16.1', 'I16.9', 'I67.4', 'O10.1', 'O10.2', 'O10.3', 'O10.4', 'O11.1', 'O11.2', 'O11.3', 'O11.4', 'O11.5', 'O11.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('I13.10', 'I13.11')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hypertension_ahrq_flag,
# MAGIC
# MAGIC -- Paralysis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('G04.1', 'G11.4', 'G80.1', 'G80.2', 'G83.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('G81.', 'G82.') OR 
# MAGIC t1.concept_code BETWEEN 'G83.0' AND 'G83.4' 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_paralysis_quan_flag,
# MAGIC
# MAGIC -- Other Neurological Disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G10', 'G11', 'G12', 'G20', 'G30', 'G35') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E75.0', 'E75.1', 'E75.4', 'F84.2', 'G13.2', 'G13.8', 'G21.4', 'G24.0', 'G24.2', 'G24.8', 'G25.4', 'G25.5', 'G31.1', 'G31.2', 'G31.8', 'G31.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('E75.23', 'E75.25', 'E75.29', 'G25.81', 'G31.01', 'G31.09', 'G32.81')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_other_neuro_quan_flag,
# MAGIC
# MAGIC -- Chronic pulmonary disease
# MAGIC MAX(
# MAGIC CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('J68.4') OR 
# MAGIC t1.concept_code BETWEEN 'J40' AND 'J47.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'J60' AND 'J67.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_chronic_pulm_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I27.8', 'I27.9', 'J68.4', 'J70.1', 'J70.3') OR 
# MAGIC t1.concept_code BETWEEN 'J40' AND 'J47.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'J60' AND 'J67.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_chronic_pulm_dis_quan_flag,
# MAGIC
# MAGIC -- Diabetes, uncomplicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('O24') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E08.0', 'E08.1', 'E08.9', 'E09.0', 'E09.1', 'E09.9', 'E10.1', 'E10.9', 'E11.0', 'E11.9', 'E13.0', 'E13.1', 'E13.9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_diab_uncomp_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E10.0', 'E10.1', 'E10.9', 'E11.0', 'E11.1', 'E11.9', 'E12.0', 'E12.1', 'E12.9', 'E13.0', 'E13.1', 'E13.9', 'E14.0', 'E14.1', 'E14.9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_diab_uncomp_quan_flag,
# MAGIC
# MAGIC -- diabetes, complicated
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'E10.2' AND 'E10.8' OR 
# MAGIC t1.concept_code BETWEEN 'E11.2' AND 'E11.8' OR 
# MAGIC t1.concept_code BETWEEN 'E12.2' AND 'E12.8' OR 
# MAGIC t1.concept_code BETWEEN 'E13.2' AND 'E13.8' OR 
# MAGIC t1.concept_code BETWEEN 'E14.2' AND 'E14.8' 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_diab_comp_quan_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E08.2', 'E08.3', 'E08.4', 'E08.5', 'E08.6', 'E08.8', 'E09.2', 'E09.3', 'E09.4', 'E09.5', 'E09.6', 'E09.8', 'E10.2', 'E10.3', 'E10.4', 'E10.5', 'E10.6', 'E10.7', 'E10.8', 'E11.2', 'E11.3', 'E11.4', 'E11.5', 'E11.6', 'E11.8', 'E13.2', 'E13.3', 'E13.4', 'E13.5', 'E13.6', 'E13.8', 'P70.2')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_diab_comp_ahrq_flag,
# MAGIC
# MAGIC -- Hyperthyroidism, AHRQ and QUAN agree.
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E89.0') OR 
# MAGIC t1.concept_code BETWEEN 'E00' AND 'E03.99'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hyperthyr_flag,
# MAGIC
# MAGIC -- Renal failure
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N18', 'N19') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I12.0', 'I13.1', 'N25.0', 'Z49.0', 'Z49.1', 'Z49.2', 'Z94.0', 'Z99.2')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_renal_fail_quan_flag,
# MAGIC
# MAGIC -- Liver disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B18', 'K73', 'K74') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K70.0', 'K70.1', 'K70.2', 'K70.3', 'K70.4', 'K70.9', 'K71.3', 'K71.4', 'K71.5', 'K71.7', 'K72.1', 'K72.9', 'K75.4', 'K76.0', 'K76.6', 'K76.9', 'Z94.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('K75.81', 'K76.89')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_liver_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B18', 'I85', 'K70') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I86.4', 'I98.2', 'K71.1', 'K71.7', 'K76.0', 'Z94.4') OR 
# MAGIC t1.concept_code BETWEEN 'K71.3' AND 'K71.5' OR 
# MAGIC t1.concept_code BETWEEN 'K72.' AND 'K74.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'K76.2' AND 'K76.9' 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_liver_dis_quan_flag,
# MAGIC
# MAGIC -- Peptic ulcer disease, excluding bleeding
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K25.7', 'K25.9', 'K26.7', 'K26.9', 'K27.7', 'K27.9', 'K28.7', 'K28.9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_peptic_ulcer_quan_flag,
# MAGIC
# MAGIC -- HIV/AIDS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B20', 'B21', 'B22', 'B23', 'B24', 'Z21')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hiv_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'B20.' AND 'B22.ZZZZ' OR
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('B24.')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hiv_quan_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code IN ('O98.73', 'O98.713', 'B97.35', 'O98.712', 'O98.719', 'O98.72', 'O98.711', 'O98.71')  
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hiv_manual_flag,
# MAGIC
# MAGIC -- Lymphoma
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('C86.0', 'C86.1', 'C86.2', 'C86.3', 'C86.4', 'C86.5', 'C86.6', 'C90.0', 'C90.1', 'C90.2', 'C90.3', 'C96.0', 'C96.2', 'C96.4', 'C96.9', 'C96.A', 'C96.Z') OR 
# MAGIC t1.concept_code BETWEEN 'C81' AND 'C85.99' OR 
# MAGIC t1.concept_code BETWEEN 'C88' AND 'C88.99' OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('D47.Z9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_lymphoma_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('C88.', 'C96.') OR 
# MAGIC t1.concept_code BETWEEN 'C81' AND 'C85.99' OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('C90.0', 'C90.2')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_lymphoma_quan_flag,
# MAGIC
# MAGIC -- metastatic cancer
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('C77', 'C78', 'C79', 'CB0', 'CB1', 'CB8', 'C80') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R18.0')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_metast_cancer_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'C77.' AND 'C80.99'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_metast_cancer_quan_flag,      
# MAGIC
# MAGIC -- Solid tumor without metastasis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('C43', 'C97') OR 
# MAGIC t1.concept_code BETWEEN 'C00' AND 'C26.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C30' AND 'C34.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C37' AND 'C41.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C45' AND 'C58.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C60' AND 'C76.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_tumor_no_metas_quan_flag,                
# MAGIC
# MAGIC -- rheumatoid arthritis/collagen vascular diseases
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M05', 'M06', 'M08', 'M32', 'M33', 'M34', 'M35', 'M36', 'M45', 'M46', 'M48', 'M49') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L90.0', 'L94.0', 'L94.1', 'L94.3', 'M12.0')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_rheum_collag_vasc_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M05', 'M06', 'M08', 'M30', 'M45' ) OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L94.0', 'L94.1', 'L94.3', 'M12.0', 'M12.3', 'M46.1', 'M46.8', 'M46.9') OR 
# MAGIC t1.concept_code BETWEEN 'M31.0' AND 'M31.3' OR
# MAGIC t1.concept_code BETWEEN 'M32.0' AND 'M35.99' 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_rheum_collag_vasc_dis_quan_flag,
# MAGIC
# MAGIC -- coagulopathy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.1', 'D69.3', 'D69.4', 'D69.5', 'D69.6') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('D75.82', 'O99.11', 'O99.12', 'O99.13') OR 
# MAGIC t1.concept_code BETWEEN 'D65' AND 'D68.99'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_coagulopath_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.1') OR 
# MAGIC t1.concept_code BETWEEN 'D65' AND 'D68.99' OR 
# MAGIC t1.concept_code BETWEEN 'D69.3' AND '69.6'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_coagulopath_quan_flag,
# MAGIC
# MAGIC -- obesity
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('E66')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_obesity_quan_flag,
# MAGIC
# MAGIC -- weight loss
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R63.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R64') OR 
# MAGIC t1.concept_code BETWEEN 'E40' AND 'E46.99'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_weight_loss_quan_flag,
# MAGIC
# MAGIC -- Fluid and electrolyte disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E86.0', 'E86.1', 'E86.9', 'E87.0', 'E87.1', 'E87.2', 'E87.3', 'E87.4', 'E87.5', 'E87.6', 'E87.8') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('E87.70', 'E87.71', 'E87.79')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_fluid_electrol_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('E86', 'E87') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('E22.2')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_fluid_electrol_dis_quan_flag,
# MAGIC
# MAGIC -- blood loss anemia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.0') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('O90.81', 'O99.01', 'O99.02', 'O99.03')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_blood_loss_anemia_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_blood_loss_anemia_quan_flag,
# MAGIC
# MAGIC -- deficiency anemia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('D51', 'D52', 'D53', 'D63') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.1', 'D50.8', 'D50.9', 'D64.9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_def_anemia_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.8', 'D50.9') OR
# MAGIC t1.concept_code BETWEEN 'D51.0' AND 'D53.99'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_def_anemia_quan_flag,
# MAGIC
# MAGIC -- alcohol abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F10')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_alc_abuse_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F10', 'E52', 'T51') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('G62.1', 'I42.6', 'K29.2', 'K70.0', 'K70.3', 'K70.9', 'Z50.2', 'Z71.4', 'Z72.1')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_alc_abuse_quan_flag,
# MAGIC
# MAGIC -- drug abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F11', 'F12', 'F13', 'F14', 'F15', 'F16', 'F18', 'F19', 'F55') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('O99.32')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_drug_abuse_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'F11.0' AND 'F16.99' OR
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F18', 'F19') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z71.5', 'Z72.2')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_drug_abuse_quan_flag,
# MAGIC
# MAGIC -- psychoses
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'F22.0' AND 'F25.99' OR
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F20', 'F28', 'F29') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('F30.2', 'F31.2', 'F31.5') 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_psychos_quan_flag,
# MAGIC
# MAGIC -- depression
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F32', 'F33') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('F34.1') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('F43.21')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_depress_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code, 1, 5) IN ('F20.4', 'F34.1', 'F41.2', 'F43.2') OR 
# MAGIC SUBSTRING(t1.concept_code, 1, 3) IN ('F32', 'F33') OR 
# MAGIC t1.concept_code BETWEEN 'F31.3' AND 'F31.5' 
# MAGIC )) THEN 1 ELSE 0 END) AS ed_depress_quan_flag,
# MAGIC
# MAGIC -- allergies
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J30', 'L23' ) OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.0', 'L50.0', 'K52.2', 'T78.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('H01.11', 'H10.45', 'H65.41')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_allergies_flag,
# MAGIC
# MAGIC --  anxiety, not related to drug abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F40', 'F41')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_anxiety_flag,
# MAGIC
# MAGIC --  asthma
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J45')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_asthma_flag,
# MAGIC
# MAGIC --  BPH
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N40')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_BPH_flag,
# MAGIC
# MAGIC --  celiac
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K90.0')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_celiac_flag,
# MAGIC
# MAGIC --  CKD
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N18')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_CKD_flag,
# MAGIC
# MAGIC --  connective tissue disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M35.1', 'M35.8', 'M35.9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_conn_tiss_dis_flag,
# MAGIC
# MAGIC --  past COVID
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('U07.1', 'B34.2') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('B92.29', 'B97.21', 'J12.81', 'J12.82')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_covid_flag,
# MAGIC
# MAGIC --  dementia and Alzheimer's
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F03', 'F01', 'F02', 'G30') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('G31.0') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('G31.83', 'G31.01')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_dementia_flag,
# MAGIC
# MAGIC --  disabilities (physical)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z73.6')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_disabilities_flag,
# MAGIC
# MAGIC --  eating disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F50')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_eating_disorder_flag,
# MAGIC
# MAGIC --  eczema
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L30.0', 'B00.0', 'L20.9') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('L20.82', 'L20.83', 'L20.84')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_eczema_flag,
# MAGIC
# MAGIC --  epilepsy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G40')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_epilepsy_flag,
# MAGIC
# MAGIC --  fibromyalgia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.7')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_fibromyalgia_flag,
# MAGIC
# MAGIC --  hemiplagia and hemiparesis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G81')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hemiplagia_flag,
# MAGIC
# MAGIC --  hepatitis C
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('B17.1', 'B18.2', 'B19.2')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_hepatitis_c_flag,
# MAGIC
# MAGIC --  IBS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K58')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_IBS_flag,
# MAGIC
# MAGIC --  immunodeficiency
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D84.9', 'D81.9', 'D82.9', 'D83.9', 'D81.0', 'D82.8', 'D80.9')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_immunodefic_flag,
# MAGIC
# MAGIC --  migraines
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G43')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_migraine_flag,
# MAGIC
# MAGIC --  multiple sclerosis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G35')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_mult_sclero_flag,
# MAGIC
# MAGIC -- myocardial infarction
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I21')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_myocard_infarc_flag,
# MAGIC
# MAGIC --  osteoarthritis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M15', 'M16', 'M17', 'M18', 'M19')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_osteoarthr_flag,
# MAGIC
# MAGIC --  PCOS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E28.2')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_PCOS_flag,
# MAGIC
# MAGIC --  TIA/CVA
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G45')
# MAGIC )) THEN 1 ELSE 0 END) AS ed_TIA_flag,
# MAGIC
# MAGIC --  Trauma/injuries, 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) BETWEEN 'S00' AND 'T35'
# MAGIC )) THEN 1 ELSE 0 END) AS ed_Trauma_flag
# MAGIC
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Just Inpatient visits.
# MAGIC
# MAGIC -- Based on SQL Query version of Charlson comorbidity indices from Chris. 
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW visit_sev_inpat_feat AS (
# MAGIC
# MAGIC -- Get observation window start and end dates (obs_start_date and obs_end_date) with each patient, join it with the condition data, filter that down to just where condition_end_date >= obs_start date and condition_start_date <= obs_end_date. 
# MAGIC WITH filt_cond AS (
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.condition_occurrence AS cond ON cond.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC   -- Tack on visit types. 
# MAGIC   RIGHT JOIN crisp_jan2022_update.visit_occurrence AS visit on cond.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC   WHERE 
# MAGIC   cond.condition_end_date >= label.obs_start AND 
# MAGIC   cond.condition_start_date <= label.obs_end AND
# MAGIC   SUBSTRING(visit.visit_source_value, 1, 9) = 'Inpatient'
# MAGIC   
# MAGIC   UNION ALL 
# MAGIC   
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM identify_long_cov_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.observation AS obs ON obs.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC   -- Tack on visit types. 
# MAGIC   RIGHT JOIN crisp_jan2022_update.visit_occurrence AS visit on obs.visit_occurrence_id = visit.visit_occurrence_id
# MAGIC   WHERE 
# MAGIC   obs.observation_date >= label.obs_start AND 
# MAGIC   obs.observation_date <= label.obs_end AND
# MAGIC   SUBSTRING(visit.visit_source_value, 1, 9) = 'Inpatient'
# MAGIC   
# MAGIC   )
# MAGIC   
# MAGIC -- Then join that with concept codes, and get relevant concept codes for each condition to make binary flags.
# MAGIC
# MAGIC SELECT 
# MAGIC t1.person_id, t1.obs_end,
# MAGIC -- congestive heart failure. 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('I09.81') OR 
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I50')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_cong_heart_fail_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I09.9', 'I11.0', 'I13.0', 'I13.2', 'I25.5', 'I42.0', 'I42.9', 'P29.0') OR 
# MAGIC t1.concept_code BETWEEN 'I42.5' AND 'I42.9' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('I43.', 'I50.')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_cong_heart_fail_quan_flag,
# MAGIC
# MAGIC -- cardiac arrhythmia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I45.6', 'I45.9', 'R00.0', 'R00.1', 'R00.8', 'T82.1', 'Z45.0', 'Z95.0') OR 
# MAGIC t1.concept_code BETWEEN 'I44.1' AND 'I44.3' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('147.', '148.', '149.')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_card_arrhy_quan_flag,
# MAGIC
# MAGIC -- valvular disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('A52.0', 'I09.1', 'I09.8') OR 
# MAGIC t1.concept_code BETWEEN 'I05' AND 'I08.99' OR 
# MAGIC t1.concept_code BETWEEN 'I34' AND 'I39.99' OR 
# MAGIC t1.concept_code BETWEEN 'Q23.0' AND 'Q23.39' OR 
# MAGIC t1.concept_code BETWEEN 'Z95.2' AND 'Z95.4' 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_valve_dis_quan_flag,
# MAGIC
# MAGIC -- pulmonary circulatory disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I28.0', 'I28.8', 'I28.9') OR 
# MAGIC t1.concept_code BETWEEN 'I26' AND 'I27.9'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_pulm_circ_disord_quan_flag,
# MAGIC
# MAGIC -- peripheral vascular disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I70', 'I71') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I73.1', 'I73.8', 'I73.9', 'I77.1', 'I79.0', 'I79.2', 'K55.1', 'K55.8', 'K55.9', 'Z95.8', 'Z95.9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_periph_vasc_dis_quan_flag,
# MAGIC
# MAGIC -- Hypertension, uncomplicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I10') 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hyperten_uncomp_quan_flag,
# MAGIC
# MAGIC -- Hypertension, complicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I11', 'I12', 'I13', 'I15') 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hyperten_comp_quan_flag,
# MAGIC
# MAGIC -- hypertension, via AHRQ
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I10') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('O10.0', 'O10.9', 'I11.9', 'I15.2', 'I15.8', 'I15.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I11.0', 'I13.0', 'I13.2', 'I12.9', 'I15.0', 'I15.1', 'I12.0', 'I16.0', 'I16.1', 'I16.9', 'I67.4', 'O10.1', 'O10.2', 'O10.3', 'O10.4', 'O11.1', 'O11.2', 'O11.3', 'O11.4', 'O11.5', 'O11.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('I13.10', 'I13.11')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hypertension_ahrq_flag,
# MAGIC
# MAGIC -- Paralysis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('G04.1', 'G11.4', 'G80.1', 'G80.2', 'G83.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('G81.', 'G82.') OR 
# MAGIC t1.concept_code BETWEEN 'G83.0' AND 'G83.4' 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_paralysis_quan_flag,
# MAGIC
# MAGIC -- Other Neurological Disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G10', 'G11', 'G12', 'G20', 'G30', 'G35') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E75.0', 'E75.1', 'E75.4', 'F84.2', 'G13.2', 'G13.8', 'G21.4', 'G24.0', 'G24.2', 'G24.8', 'G25.4', 'G25.5', 'G31.1', 'G31.2', 'G31.8', 'G31.9') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('E75.23', 'E75.25', 'E75.29', 'G25.81', 'G31.01', 'G31.09', 'G32.81')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_other_neuro_quan_flag,
# MAGIC
# MAGIC -- Chronic pulmonary disease
# MAGIC MAX(
# MAGIC CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('J68.4') OR 
# MAGIC t1.concept_code BETWEEN 'J40' AND 'J47.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'J60' AND 'J67.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_chronic_pulm_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I27.8', 'I27.9', 'J68.4', 'J70.1', 'J70.3') OR 
# MAGIC t1.concept_code BETWEEN 'J40' AND 'J47.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'J60' AND 'J67.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_chronic_pulm_dis_quan_flag,
# MAGIC
# MAGIC -- Diabetes, uncomplicated
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('O24') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E08.0', 'E08.1', 'E08.9', 'E09.0', 'E09.1', 'E09.9', 'E10.1', 'E10.9', 'E11.0', 'E11.9', 'E13.0', 'E13.1', 'E13.9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_diab_uncomp_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E10.0', 'E10.1', 'E10.9', 'E11.0', 'E11.1', 'E11.9', 'E12.0', 'E12.1', 'E12.9', 'E13.0', 'E13.1', 'E13.9', 'E14.0', 'E14.1', 'E14.9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_diab_uncomp_quan_flag,
# MAGIC
# MAGIC -- diabetes, complicated
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'E10.2' AND 'E10.8' OR 
# MAGIC t1.concept_code BETWEEN 'E11.2' AND 'E11.8' OR 
# MAGIC t1.concept_code BETWEEN 'E12.2' AND 'E12.8' OR 
# MAGIC t1.concept_code BETWEEN 'E13.2' AND 'E13.8' OR 
# MAGIC t1.concept_code BETWEEN 'E14.2' AND 'E14.8' 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_diab_comp_quan_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E08.2', 'E08.3', 'E08.4', 'E08.5', 'E08.6', 'E08.8', 'E09.2', 'E09.3', 'E09.4', 'E09.5', 'E09.6', 'E09.8', 'E10.2', 'E10.3', 'E10.4', 'E10.5', 'E10.6', 'E10.7', 'E10.8', 'E11.2', 'E11.3', 'E11.4', 'E11.5', 'E11.6', 'E11.8', 'E13.2', 'E13.3', 'E13.4', 'E13.5', 'E13.6', 'E13.8', 'P70.2')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_diab_comp_ahrq_flag,
# MAGIC
# MAGIC -- Hyperthyroidism, AHRQ and QUAN agree.
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E89.0') OR 
# MAGIC t1.concept_code BETWEEN 'E00' AND 'E03.99'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hyperthyr_flag,
# MAGIC
# MAGIC -- Renal failure
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N18', 'N19') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I12.0', 'I13.1', 'N25.0', 'Z49.0', 'Z49.1', 'Z49.2', 'Z94.0', 'Z99.2')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_renal_fail_quan_flag,
# MAGIC
# MAGIC -- Liver disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B18', 'K73', 'K74') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K70.0', 'K70.1', 'K70.2', 'K70.3', 'K70.4', 'K70.9', 'K71.3', 'K71.4', 'K71.5', 'K71.7', 'K72.1', 'K72.9', 'K75.4', 'K76.0', 'K76.6', 'K76.9', 'Z94.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('K75.81', 'K76.89')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_liver_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B18', 'I85', 'K70') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I86.4', 'I98.2', 'K71.1', 'K71.7', 'K76.0', 'Z94.4') OR 
# MAGIC t1.concept_code BETWEEN 'K71.3' AND 'K71.5' OR 
# MAGIC t1.concept_code BETWEEN 'K72.' AND 'K74.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'K76.2' AND 'K76.9' 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_liver_dis_quan_flag,
# MAGIC
# MAGIC -- Peptic ulcer disease, excluding bleeding
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K25.7', 'K25.9', 'K26.7', 'K26.9', 'K27.7', 'K27.9', 'K28.7', 'K28.9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_peptic_ulcer_quan_flag,
# MAGIC
# MAGIC -- HIV/AIDS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('B20', 'B21', 'B22', 'B23', 'B24', 'Z21')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hiv_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'B20.' AND 'B22.ZZZZ' OR
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('B24.')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hiv_quan_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code IN ('O98.73', 'O98.713', 'B97.35', 'O98.712', 'O98.719', 'O98.72', 'O98.711', 'O98.71')  
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hiv_manual_flag,
# MAGIC
# MAGIC -- Lymphoma
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('C86.0', 'C86.1', 'C86.2', 'C86.3', 'C86.4', 'C86.5', 'C86.6', 'C90.0', 'C90.1', 'C90.2', 'C90.3', 'C96.0', 'C96.2', 'C96.4', 'C96.9', 'C96.A', 'C96.Z') OR 
# MAGIC t1.concept_code BETWEEN 'C81' AND 'C85.99' OR 
# MAGIC t1.concept_code BETWEEN 'C88' AND 'C88.99' OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('D47.Z9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_lymphoma_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('C88.', 'C96.') OR 
# MAGIC t1.concept_code BETWEEN 'C81' AND 'C85.99' OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('C90.0', 'C90.2')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_lymphoma_quan_flag,
# MAGIC
# MAGIC -- metastatic cancer
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('C77', 'C78', 'C79', 'CB0', 'CB1', 'CB8', 'C80') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R18.0')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_metast_cancer_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'C77.' AND 'C80.99'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_metast_cancer_quan_flag,      
# MAGIC
# MAGIC -- Solid tumor without metastasis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('C43', 'C97') OR 
# MAGIC t1.concept_code BETWEEN 'C00' AND 'C26.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C30' AND 'C34.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C37' AND 'C41.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C45' AND 'C58.ZZZZ' OR 
# MAGIC t1.concept_code BETWEEN 'C60' AND 'C76.ZZZZ'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_tumor_no_metas_quan_flag,                
# MAGIC
# MAGIC -- rheumatoid arthritis/collagen vascular diseases
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M05', 'M06', 'M08', 'M32', 'M33', 'M34', 'M35', 'M36', 'M45', 'M46', 'M48', 'M49') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L90.0', 'L94.0', 'L94.1', 'L94.3', 'M12.0')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_rheum_collag_vasc_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M05', 'M06', 'M08', 'M30', 'M45' ) OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L94.0', 'L94.1', 'L94.3', 'M12.0', 'M12.3', 'M46.1', 'M46.8', 'M46.9') OR 
# MAGIC t1.concept_code BETWEEN 'M31.0' AND 'M31.3' OR
# MAGIC t1.concept_code BETWEEN 'M32.0' AND 'M35.99' 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_rheum_collag_vasc_dis_quan_flag,
# MAGIC
# MAGIC -- coagulopathy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.1', 'D69.3', 'D69.4', 'D69.5', 'D69.6') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('D75.82', 'O99.11', 'O99.12', 'O99.13') OR 
# MAGIC t1.concept_code BETWEEN 'D65' AND 'D68.99'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_coagulopath_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.1') OR 
# MAGIC t1.concept_code BETWEEN 'D65' AND 'D68.99' OR 
# MAGIC t1.concept_code BETWEEN 'D69.3' AND '69.6'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_coagulopath_quan_flag,
# MAGIC
# MAGIC -- obesity
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('E66')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_obesity_quan_flag,
# MAGIC
# MAGIC -- weight loss
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R63.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R64') OR 
# MAGIC t1.concept_code BETWEEN 'E40' AND 'E46.99'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_weight_loss_quan_flag,
# MAGIC
# MAGIC -- Fluid and electrolyte disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E86.0', 'E86.1', 'E86.9', 'E87.0', 'E87.1', 'E87.2', 'E87.3', 'E87.4', 'E87.5', 'E87.6', 'E87.8') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('E87.70', 'E87.71', 'E87.79')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_fluid_electrol_dis_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('E86', 'E87') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('E22.2')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_fluid_electrol_dis_quan_flag,
# MAGIC
# MAGIC -- blood loss anemia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.0') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('O90.81', 'O99.01', 'O99.02', 'O99.03')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_blood_loss_anemia_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_blood_loss_anemia_quan_flag,
# MAGIC
# MAGIC -- deficiency anemia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('D51', 'D52', 'D53', 'D63') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.1', 'D50.8', 'D50.9', 'D64.9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_def_anemia_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D50.8', 'D50.9') OR
# MAGIC t1.concept_code BETWEEN 'D51.0' AND 'D53.99'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_def_anemia_quan_flag,
# MAGIC
# MAGIC -- alcohol abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F10')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_alc_abuse_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F10', 'E52', 'T51') OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('G62.1', 'I42.6', 'K29.2', 'K70.0', 'K70.3', 'K70.9', 'Z50.2', 'Z71.4', 'Z72.1')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_alc_abuse_quan_flag,
# MAGIC
# MAGIC -- drug abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F11', 'F12', 'F13', 'F14', 'F15', 'F16', 'F18', 'F19', 'F55') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('O99.32')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_drug_abuse_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'F11.0' AND 'F16.99' OR
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F18', 'F19') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z71.5', 'Z72.2')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_drug_abuse_quan_flag,
# MAGIC
# MAGIC -- psychoses
# MAGIC MAX(CASE WHEN ((
# MAGIC t1.concept_code BETWEEN 'F22.0' AND 'F25.99' OR
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F20', 'F28', 'F29') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('F30.2', 'F31.2', 'F31.5') 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_psychos_quan_flag,
# MAGIC
# MAGIC -- depression
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F32', 'F33') OR 
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('F34.1') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('F43.21')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_depress_ahrq_flag,
# MAGIC
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code, 1, 5) IN ('F20.4', 'F34.1', 'F41.2', 'F43.2') OR 
# MAGIC SUBSTRING(t1.concept_code, 1, 3) IN ('F32', 'F33') OR 
# MAGIC t1.concept_code BETWEEN 'F31.3' AND 'F31.5' 
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_depress_quan_flag,
# MAGIC
# MAGIC -- allergies
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J30', 'L23' ) OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D69.0', 'L50.0', 'K52.2', 'T78.4') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('H01.11', 'H10.45', 'H65.41')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_allergies_flag,
# MAGIC
# MAGIC --  anxiety, not related to drug abuse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F40', 'F41')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_anxiety_flag,
# MAGIC
# MAGIC --  asthma
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('J45')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_asthma_flag,
# MAGIC
# MAGIC --  BPH
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N40')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_BPH_flag,
# MAGIC
# MAGIC --  celiac
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K90.0')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_celiac_flag,
# MAGIC
# MAGIC --  CKD
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N18')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_CKD_flag,
# MAGIC
# MAGIC --  connective tissue disease
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M35.1', 'M35.8', 'M35.9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_conn_tiss_dis_flag,
# MAGIC
# MAGIC --  past COVID
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('U07.1', 'B34.2') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('B92.29', 'B97.21', 'J12.81', 'J12.82')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_covid_flag,
# MAGIC
# MAGIC --  dementia and Alzheimer's
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F03', 'F01', 'F02', 'G30') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('G31.0') OR 
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('G31.83', 'G31.01')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_dementia_flag,
# MAGIC
# MAGIC --  disabilities (physical)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('Z73.6')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_disabilities_flag,
# MAGIC
# MAGIC --  eating disorders
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F50')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_eating_disorder_flag,
# MAGIC
# MAGIC --  eczema
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L30.0', 'B00.0', 'L20.9') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('L20.82', 'L20.83', 'L20.84')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_eczema_flag,
# MAGIC
# MAGIC --  epilepsy
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G40')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_epilepsy_flag,
# MAGIC
# MAGIC --  fibromyalgia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.7')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_fibromyalgia_flag,
# MAGIC
# MAGIC --  hemiplagia and hemiparesis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G81')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hemiplagia_flag,
# MAGIC
# MAGIC --  hepatitis C
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('B17.1', 'B18.2', 'B19.2')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_hepatitis_c_flag,
# MAGIC
# MAGIC --  IBS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K58')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_IBS_flag,
# MAGIC
# MAGIC --  immunodeficiency
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('D84.9', 'D81.9', 'D82.9', 'D83.9', 'D81.0', 'D82.8', 'D80.9')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_immunodefic_flag,
# MAGIC
# MAGIC --  migraines
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G43')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_migraine_flag,
# MAGIC
# MAGIC --  multiple sclerosis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G35')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_mult_sclero_flag,
# MAGIC
# MAGIC -- myocardial infarction
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I21')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_myocard_infarc_flag,
# MAGIC
# MAGIC --  osteoarthritis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('M15', 'M16', 'M17', 'M18', 'M19')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_osteoarthr_flag,
# MAGIC
# MAGIC --  PCOS
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('E28.2')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_PCOS_flag,
# MAGIC
# MAGIC --  TIA/CVA
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G45')
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_TIA_flag,
# MAGIC
# MAGIC --  Trauma/injuries, 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) BETWEEN 'S00' AND 'T35'
# MAGIC )) THEN 1 ELSE 0 END) AS inpat_Trauma_flag
# MAGIC
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# Fill in 0s for patients in the label space missing condition data, under the assumption they had none of them. 
def fill_in_missing(schema_name, table_name):
  feat_with_nans = spark.table(table_name)
  people_with_labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
  feat_with_nans = feat_with_nans.join(people_with_labels, on = ['person_id', 'obs_end'], how = 'right')
  feat_without_nans = feat_with_nans.fillna(0)
  feat_without_nans = feat_without_nans.orderBy('person_id')
  print('number of samples: ' + str(feat_without_nans.count()))

  # Find proportion of samples with category documented
  feat_prop = feat_without_nans.drop('person_id', 'obs_end')
  feat_prop = feat_prop.select(*[mean(col_name).alias(col_name) for col_name in feat_prop.columns])
  display(feat_prop)

  # Save off result into table. 
  feat_without_nans.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + '.' + table_name)
  display(feat_without_nans)
  
fill_in_missing(schema_name, 'visit_sev_outpat_feat')
fill_in_missing(schema_name, 'visit_sev_ed_feat')
fill_in_missing(schema_name, 'visit_sev_inpat_feat')

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE identify_long_cov.elix_feat;
# MAGIC

# COMMAND ----------

