# Databricks notebook source
# MAGIC %md
# MAGIC This notebook looks at the condition_occurrence and the observation Table, both of which use ICD10CM vocabularies as their sources.
# MAGIC
# MAGIC Looks specifically for LC symptoms. Will be used as both features and potentially as a way to screen out controls that are likely cases. 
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
schema_name = 'pos_cov_test_pred_long_cov_visit_v2'
omop_schema_name = 'omop_vocab'
data_schema_name = 'crisp_jan2022_update'

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Pulls LC symptoms post-COVID, for possible sample filtering. Make sure you're using LC prediction label space for this. 
# MAGIC
# MAGIC -- Filter down data just to relevant time frames by subbing out the table in FROM in filt_cond
# MAGIC
# MAGIC -- Implement range join optimization when you have a chance. 
# MAGIC
# MAGIC -- CREATE OR REPLACE TABLE identify_long_cov.cond_feat AS (
# MAGIC CREATE OR REPLACE VIEW symptoms_post_covid AS (
# MAGIC
# MAGIC -- Get observation window start and end dates (obs_start_date and obs_end_date) with each patient, join it with the condition data, filter that down to just where condition_end_date >= obs_start date and condition_start_date <= obs_end_date. 
# MAGIC WITH filt_cond AS (
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM pos_cov_test_pred_long_cov_visit_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.condition_occurrence AS cond ON cond.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = cond.condition_source_concept_id 
# MAGIC   WHERE 
# MAGIC   cond.condition_end_date >= date_add(label.obs_end, 30) AND 
# MAGIC   cond.condition_start_date <= date_add(label.obs_end, 90)
# MAGIC   
# MAGIC   UNION ALL 
# MAGIC   
# MAGIC   SELECT label.person_id, label.obs_end, conc.concept_code
# MAGIC   FROM pos_cov_test_pred_long_cov_visit_v2.labels AS label
# MAGIC   INNER JOIN crisp_jan2022_update.observation AS obs ON obs.person_id = label.person_id
# MAGIC   -- Gets concepts codes. 
# MAGIC   RIGHT JOIN omop_vocab.concept AS conc ON conc.concept_id = obs.observation_source_concept_id 
# MAGIC   WHERE 
# MAGIC   obs.observation_date >= date_add(label.obs_end, 30) AND 
# MAGIC   obs.observation_date <= date_add(label.obs_end, 90)
# MAGIC   
# MAGIC   )
# MAGIC   
# MAGIC -- Then join that with concept codes, and get relevant concept codes for each condition to make binary flags.
# MAGIC
# MAGIC SELECT 
# MAGIC t1.person_id, t1.obs_end,
# MAGIC -- anhedonia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R45.84') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_anhedonia_flag,
# MAGIC
# MAGIC -- anosmia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R43.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_anosmia_flag,
# MAGIC
# MAGIC -- acid reflux
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K21') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_acid_reflux_flag,
# MAGIC
# MAGIC -- anxiety
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('F40', 'F41') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('F43.22')
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_anxiety_symp_flag,
# MAGIC
# MAGIC -- appetite loss/anorexia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R63.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_appetite_loss_flag,
# MAGIC
# MAGIC -- arrhythmias
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('I45.6', 'I45.9', 'R00.0', 'R00.1', 'R00.8', 'T82.1', 'Z45.0', 'Z95.0') OR 
# MAGIC t1.concept_code BETWEEN 'I44.1' AND 'I44.3' OR 
# MAGIC SUBSTRING(t1.concept_code,1,4) IN ('147.', '148.', '149.')
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_arrhythmia_flag,
# MAGIC
# MAGIC -- asthenia/weakness
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R53.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_weakness_flag,
# MAGIC
# MAGIC -- bloating
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R14.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_bloating_flag,
# MAGIC
# MAGIC -- bowel incontinence
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R15') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_bowel_incontinence_flag,
# MAGIC
# MAGIC -- bulging varicose veins
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('I83', 'I86') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_varicose_vein_flag,
# MAGIC
# MAGIC -- chest pain 
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R07') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_chest_pain_flag,
# MAGIC
# MAGIC -- chills
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R68.83') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R50.9')
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_chills_flag,
# MAGIC
# MAGIC -- constipation
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K59.0', 'R15.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_constipation_flag,
# MAGIC
# MAGIC -- cough
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R05') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('G44.83')
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_cough_flag,
# MAGIC
# MAGIC -- depression
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code, 1, 5) IN ('F20.4', 'F34.1', 'F41.2', 'F43.2') OR 
# MAGIC SUBSTRING(t1.concept_code, 1, 3) IN ('F32', 'F33') OR 
# MAGIC t1.concept_code BETWEEN 'F31.3' AND 'F31.5' 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_depression_flag,
# MAGIC
# MAGIC -- dermatographia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('L50.3') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_dermatographia_flag,
# MAGIC
# MAGIC -- diarrhea
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K59.1', 'R19.7', 'K58.0', 'R11.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_diarrhea_flag,
# MAGIC
# MAGIC -- dizziness/vertigo
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R42') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_vertigo_flag,
# MAGIC
# MAGIC -- dry eye
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('H16.2') OR
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('H04.12')
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_dry_eye_flag,
# MAGIC
# MAGIC -- dry mouth
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R68.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_dry_mouth_flag,
# MAGIC
# MAGIC -- dysphagia (difficulty swallowing)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R13.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_dysphagia_flag,
# MAGIC
# MAGIC -- dyspnea
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R06.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_dyspnea_flag,
# MAGIC
# MAGIC -- ejaculation difficulty
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('N53.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_ejac_diffic_flag,
# MAGIC
# MAGIC -- fainting/syncope/collapse
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R55') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_syncope_flag,
# MAGIC
# MAGIC -- fever
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R50') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_fever_flag,
# MAGIC
# MAGIC -- gastritis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K29') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_gastritis_flag,
# MAGIC
# MAGIC -- general pains
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R52') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_general_pain_flag,
# MAGIC
# MAGIC -- hair loss
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('L65') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_hair_loss_flag,
# MAGIC
# MAGIC --  headache
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G43', 'G44', 'R51')
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_headache_flag,
# MAGIC
# MAGIC -- hemoptysis
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R04.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_hemoptysis_flag,
# MAGIC
# MAGIC -- -- hot flashes, couldn't find specific relevant ICD code.
# MAGIC -- MAX(CASE WHEN ((
# MAGIC -- SUBSTRING(t1.concept_code,1,3) IN ('') 
# MAGIC -- )) THEN 1 ELSE 0 END) AS post_covid_,
# MAGIC
# MAGIC -- insomnia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G47') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_insomnia_flag,
# MAGIC
# MAGIC -- indigestion/dyspepsia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('K30') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_indigestion_flag,
# MAGIC
# MAGIC -- joint pain
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M25.5') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_joint_pain_flag,
# MAGIC
# MAGIC -- limb pain
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.6') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_limb_pain_flag,
# MAGIC
# MAGIC -- low temperature
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R68.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_low_temp_flag,
# MAGIC
# MAGIC -- malaise/fatigue
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R53') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_fatigue_flag,
# MAGIC
# MAGIC -- menorrhagia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('N92.2', 'N92.4', 'N92.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_menorrhagia_flag,
# MAGIC
# MAGIC -- menstrual issues
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('N94') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_menstrual_issues_flag,
# MAGIC
# MAGIC -- mouth ulcer
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('K12.0') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_mouth_ulcer_flag,
# MAGIC
# MAGIC -- muscle spasms
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('M62.83') OR
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R25.2')
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_muscle_spasm_flag,
# MAGIC
# MAGIC -- myalgia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('M79.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_myalgia_flag,
# MAGIC
# MAGIC -- nasal congestion
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R09.81') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_nasal_congest_flag,
# MAGIC
# MAGIC -- nausea/vomiting
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R11') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_nausea_vomit_flag,
# MAGIC
# MAGIC -- other brain disorder
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('G93') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_other_brain_disord_flag,
# MAGIC
# MAGIC -- paresthesia (pins and needles)
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R20.2') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_paresthesia_flag,
# MAGIC
# MAGIC -- petechia
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R23.3') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_petechia_flag,
# MAGIC
# MAGIC -- phlegm/sputum
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R09.3') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_sputum_flag,
# MAGIC
# MAGIC -- polyuria
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R35') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_polyuria_flag,
# MAGIC
# MAGIC -- rash
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R21') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_rash_flag,
# MAGIC
# MAGIC -- reduced libido
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,6) IN ('R68.82') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_reduce_libido_flag,
# MAGIC
# MAGIC -- red eye
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('H10') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_red_eye_flag,
# MAGIC
# MAGIC -- sneezing
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('R06.7') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_sneezing_flag,
# MAGIC
# MAGIC -- sweats
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,3) IN ('R61') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_sweating_flag,
# MAGIC
# MAGIC -- tinnitus
# MAGIC MAX(CASE WHEN ((
# MAGIC SUBSTRING(t1.concept_code,1,5) IN ('H93.1') 
# MAGIC )) THEN 1 ELSE 0 END) AS post_covid_tinnitus_flag
# MAGIC
# MAGIC -- Gets the filtered condition data.
# MAGIC FROM filt_cond AS t1
# MAGIC GROUP BY t1.person_id, t1.obs_end
# MAGIC )
# MAGIC

# COMMAND ----------

# Fill in 0s for patients in the label space missing condition data, under the assumption they had none of them. 
feat_with_nans = spark.table('symptoms_post_covid')
people_with_labels = spark.table('pos_cov_test_pred_long_cov_visit_v2.labels').select('person_id', 'obs_end', 'label')
feat_with_nans = feat_with_nans.join(people_with_labels, on = ['person_id', 'obs_end'], how = 'right')
feat_without_nans = feat_with_nans.fillna(0)
feat_without_nans = feat_without_nans.orderBy('person_id')
print('number of samples: ' + str(feat_without_nans.count()))

# Find proportion of samples with Elixhauser category documented
feat_prop = feat_without_nans.drop('person_id', 'obs_end')
feat_prop = feat_prop.select(*[mean(col_name).alias(col_name) for col_name in feat_prop.columns])
display(feat_prop)

# Save off result into table. 
feat_without_nans.write.mode("overwrite").saveAsTable('pos_cov_test_pred_long_cov_visit_v2.symptoms_post_covid')
display(feat_without_nans)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit_v2.symptoms_post_covid;
# MAGIC

# COMMAND ----------

# Get column names.
feat_without_nans.columns

# COMMAND ----------

# Count up Post-COVID symptoms.
post_symp = feat_without_nans.withColumn('total_post_symptoms',  col('post_covid_anhedonia_flag') + 
                                                                 col('post_covid_anosmia_flag') + 
                                                                 col('post_covid_acid_reflux_flag') + 
                                                                 col('post_covid_anxiety_symp_flag') + 
                                                                 col('post_covid_appetite_loss_flag') + 
                                                                 col('post_covid_arrhythmia_flag') + 
                                                                 col('post_covid_weakness_flag') + 
                                                                 col('post_covid_bloating_flag') + 
                                                                 col('post_covid_bowel_incontinence_flag') + 
                                                                 col('post_covid_varicose_vein_flag') + 
                                                                 col('post_covid_chest_pain_flag') + 
                                                                 col('post_covid_chills_flag') + 
                                                                 col('post_covid_constipation_flag') + 
                                                                 col('post_covid_cough_flag') + 
                                                                 col('post_covid_depression_flag') + 
                                                                 col('post_covid_dermatographia_flag') + 
                                                                 col('post_covid_diarrhea_flag') + 
                                                                 col('post_covid_vertigo_flag') + 
                                                                 col('post_covid_dry_eye_flag') + 
                                                                 col('post_covid_dry_mouth_flag') + 
                                                                 col('post_covid_dysphagia_flag') + 
                                                                 col('post_covid_dyspnea_flag') + 
                                                                 col('post_covid_ejac_diffic_flag') + 
                                                                 col('post_covid_syncope_flag') + 
                                                                 col('post_covid_fever_flag') + 
                                                                 col('post_covid_gastritis_flag') + 
                                                                 col('post_covid_general_pain_flag') + 
                                                                 col('post_covid_hair_loss_flag') + 
                                                                 col('post_covid_headache_flag') + 
                                                                 col('post_covid_hemoptysis_flag') + 
                                                                 col('post_covid_insomnia_flag') + 
                                                                 col('post_covid_indigestion_flag') + 
                                                                 col('post_covid_joint_pain_flag') + 
                                                                 col('post_covid_limb_pain_flag') + 
                                                                 col('post_covid_low_temp_flag') + 
                                                                 col('post_covid_fatigue_flag') + 
                                                                 col('post_covid_menorrhagia_flag') + 
                                                                 col('post_covid_menstrual_issues_flag') + 
                                                                 col('post_covid_mouth_ulcer_flag') + 
                                                                 col('post_covid_muscle_spasm_flag') + 
                                                                 col('post_covid_myalgia_flag') + 
                                                                 col('post_covid_nasal_congest_flag') + 
                                                                 col('post_covid_nausea_vomit_flag') + 
                                                                 col('post_covid_other_brain_disord_flag') + 
                                                                 col('post_covid_paresthesia_flag') + 
                                                                 col('post_covid_petechia_flag') + 
                                                                 col('post_covid_sputum_flag') + 
                                                                 col('post_covid_polyuria_flag') + 
                                                                 col('post_covid_rash_flag') + 
                                                                 col('post_covid_reduce_libido_flag') + 
                                                                 col('post_covid_red_eye_flag') + 
                                                                 col('post_covid_sneezing_flag') + 
                                                                 col('post_covid_sweating_flag') + 
                                                                 col('post_covid_tinnitus_flag') )

df = post_symp.toPandas()
df_pos = df[df['label'] == 1]
df_neg = df[df['label'] == 0]


plt.figure()
plt.xlabel('# of Symptoms')
plt.ylabel('# of Patients')
plt.title('Post-COVID Symptom Count among B94.8 Patients, n=' + str(df_pos.shape[0]))
df_pos['total_post_symptoms'].hist(bins = 13, weights=np.ones_like(df_pos.index) / len(df_pos.index))

plt.figure()
plt.xlabel('# of Symptoms')
plt.ylabel('# of Patients')
plt.title('Post-COVID Symptom Count among non-B94.8 Patients, n=' + str(df_neg.shape[0]))
df_neg['total_post_symptoms'].hist(bins = 14, weights=np.ones_like(df_neg.index) / len(df_neg.index))

print('B94.8 Patients: Median [IQR]')
print(df_pos['total_post_symptoms'].median(), '[', df_pos['total_post_symptoms'].quantile(0.25), ',', df_pos['total_post_symptoms'].quantile(0.75), ']')
print('non B94.8 Patients: Median [IQR]')
print(df_neg['total_post_symptoms'].median(), '[', df_neg['total_post_symptoms'].quantile(0.25), ',', df_neg['total_post_symptoms'].quantile(0.75), ']')
print('B94.8 Patients: Mean [St. Dev.]')
print(df_pos['total_post_symptoms'].mean(), '[', df_pos['total_post_symptoms'].std(), ']')
print('non B94.8 Patients: Mean [St. Dev.]')
print(df_neg['total_post_symptoms'].mean(), '[', df_neg['total_post_symptoms'].std(), ']')

# COMMAND ----------

# Load in pre-COVID symptoms.
pre_symp = spark.table('pos_cov_test_pred_long_cov_visit_v2.symptoms_feat')
# Count them up. 
pre_symp = pre_symp.withColumn('total_pre_symptoms',  col('anhedonia_flag') + 
                                                       col('anosmia_flag') + 
                                                       col('acid_reflux_flag') + 
                                                       col('anxiety_symp_flag') + 
                                                       col('appetite_loss_flag') + 
                                                       col('arrhythmia_flag') + 
                                                       col('weakness_flag') + 
                                                       col('bloating_flag') + 
                                                       col('bowel_incontinence_flag') + 
                                                       col('varicose_vein_flag') + 
                                                       col('chest_pain_flag') + 
                                                       col('chills_flag') + 
                                                       col('constipation_flag') + 
                                                       col('cough_flag') + 
                                                       col('depression_flag') + 
                                                       col('dermatographia_flag') + 
                                                       col('diarrhea_flag') + 
                                                       col('vertigo_flag') + 
                                                       col('dry_eye_flag') + 
                                                       col('dry_mouth_flag') + 
                                                       col('dysphagia_flag') + 
                                                       col('dyspnea_flag') + 
                                                       col('ejac_diffic_flag') + 
                                                       col('syncope_flag') + 
                                                       col('fever_flag') + 
                                                       col('gastritis_flag') + 
                                                       col('general_pain_flag') + 
                                                       col('hair_loss_flag') + 
                                                       col('headache_flag') + 
                                                       col('hemoptysis_flag') + 
                                                       col('insomnia_flag') + 
                                                       col('indigestion_flag') + 
                                                       col('joint_pain_flag') + 
                                                       col('limb_pain_flag') + 
                                                       col('low_temp_flag') + 
                                                       col('fatigue_flag') + 
                                                       col('menorrhagia_flag') + 
                                                       col('menstrual_issues_flag') + 
                                                       col('mouth_ulcer_flag') + 
                                                       col('muscle_spasm_flag') + 
                                                       col('myalgia_flag') + 
                                                       col('nasal_congest_flag') + 
                                                       col('nausea_vomit_flag') + 
                                                       col('other_brain_disord_flag') + 
                                                       col('paresthesia_flag') + 
                                                       col('petechia_flag') + 
                                                       col('sputum_flag') + 
                                                       col('polyuria_flag') + 
                                                       col('rash_flag') + 
                                                       col('reduce_libido_flag') + 
                                                       col('red_eye_flag') + 
                                                       col('sneezing_flag') + 
                                                       col('sweating_flag') + 
                                                       col('tinnitus_flag') )


# COMMAND ----------

# Put them together. 
both = pre_symp.join(post_symp, on = ['person_id', 'obs_end'], how = 'inner')

# Find differences between pre and post symptoms. 
both = both.withColumn('anhedonia_new', ( (col('post_covid_anhedonia_flag') == 1) & (col('anhedonia_flag') == 0) ).cast('integer') )
both = both.withColumn('anosmia_new', ( (col('post_covid_anosmia_flag') == 1) & (col('anosmia_flag') == 0) ).cast('integer') )
both = both.withColumn('acid_reflux_new', ( (col('post_covid_acid_reflux_flag') == 1) & (col('acid_reflux_flag') == 0) ).cast('integer') )
both = both.withColumn('anxiety_symp_new', ( (col('post_covid_anxiety_symp_flag') == 1) & (col('anxiety_symp_flag') == 0) ).cast('integer') )
both = both.withColumn('appetite_loss_new', ( (col('post_covid_appetite_loss_flag') == 1) & (col('appetite_loss_flag') == 0) ).cast('integer') )
both = both.withColumn('arrhythmia_new', ( (col('post_covid_arrhythmia_flag') == 1) & (col('arrhythmia_flag') == 0) ).cast('integer') )
both = both.withColumn('weakness_new', ( (col('post_covid_weakness_flag') == 1) & (col('weakness_flag') == 0) ).cast('integer') )
both = both.withColumn('bloating_new', ( (col('post_covid_bloating_flag') == 1) & (col('bloating_flag') == 0) ).cast('integer') )
both = both.withColumn('bowel_incontinence_new', ( (col('post_covid_bowel_incontinence_flag') == 1) & (col('bowel_incontinence_flag') == 0) ).cast('integer') )
both = both.withColumn('varicose_vein_new', ( (col('post_covid_varicose_vein_flag') == 1) & (col('varicose_vein_flag') == 0) ).cast('integer') )
both = both.withColumn('chest_pain_new', ( (col('post_covid_chest_pain_flag') == 1) & (col('chest_pain_flag') == 0) ).cast('integer') )
both = both.withColumn('chills_new', ( (col('post_covid_chills_flag') == 1) & (col('chills_flag') == 0) ).cast('integer') )
both = both.withColumn('constipation_new', ( (col('post_covid_constipation_flag') == 1) & (col('constipation_flag') == 0) ).cast('integer') )
both = both.withColumn('cough_new', ( (col('post_covid_cough_flag') == 1) & (col('cough_flag') == 0) ).cast('integer') )
both = both.withColumn('depression_new', ( (col('post_covid_depression_flag') == 1) & (col('depression_flag') == 0) ).cast('integer') )
both = both.withColumn('dermatographia_new', ( (col('post_covid_dermatographia_flag') == 1) & (col('dermatographia_flag') == 0) ).cast('integer') )
both = both.withColumn('diarrhea_new', ( (col('post_covid_diarrhea_flag') == 1) & (col('diarrhea_flag') == 0) ).cast('integer') )
both = both.withColumn('vertigo_new', ( (col('post_covid_vertigo_flag') == 1) & (col('vertigo_flag') == 0) ).cast('integer') )
both = both.withColumn('dry_eye_new', ( (col('post_covid_dry_eye_flag') == 1) & (col('dry_eye_flag') == 0) ).cast('integer') )
both = both.withColumn('dry_mouth_new', ( (col('post_covid_dry_mouth_flag') == 1) & (col('dry_mouth_flag') == 0) ).cast('integer') )
both = both.withColumn('dysphagia_new', ( (col('post_covid_dysphagia_flag') == 1) & (col('dysphagia_flag') == 0) ).cast('integer') )
both = both.withColumn('dyspnea_new', ( (col('post_covid_dyspnea_flag') == 1) & (col('dyspnea_flag') == 0) ).cast('integer') )
both = both.withColumn('ejac_diffic_new', ( (col('post_covid_ejac_diffic_flag') == 1) & (col('ejac_diffic_flag') == 0) ).cast('integer') )
both = both.withColumn('syncope_new', ( (col('post_covid_syncope_flag') == 1) & (col('syncope_flag') == 0) ).cast('integer') )
both = both.withColumn('fever_new', ( (col('post_covid_fever_flag') == 1) & (col('fever_flag') == 0) ).cast('integer') )
both = both.withColumn('gastritis_new', ( (col('post_covid_gastritis_flag') == 1) & (col('gastritis_flag') == 0) ).cast('integer') )
both = both.withColumn('general_pain_new', ( (col('post_covid_general_pain_flag') == 1) & (col('general_pain_flag') == 0) ).cast('integer') )
both = both.withColumn('hair_loss_new', ( (col('post_covid_hair_loss_flag') == 1) & (col('hair_loss_flag') == 0) ).cast('integer') )
both = both.withColumn('headache_new', ( (col('post_covid_headache_flag') == 1) & (col('headache_flag') == 0) ).cast('integer') )
both = both.withColumn('hemoptysis_new', ( (col('post_covid_hemoptysis_flag') == 1) & (col('hemoptysis_flag') == 0) ).cast('integer') )
both = both.withColumn('insomnia_new', ( (col('post_covid_insomnia_flag') == 1) & (col('insomnia_flag') == 0) ).cast('integer') )
both = both.withColumn('indigestion_new', ( (col('post_covid_indigestion_flag') == 1) & (col('indigestion_flag') == 0) ).cast('integer') )
both = both.withColumn('joint_pain_new', ( (col('post_covid_joint_pain_flag') == 1) & (col('joint_pain_flag') == 0) ).cast('integer') )
both = both.withColumn('limb_pain_new', ( (col('post_covid_limb_pain_flag') == 1) & (col('limb_pain_flag') == 0) ).cast('integer') )
both = both.withColumn('low_temp_new', ( (col('post_covid_low_temp_flag') == 1) & (col('low_temp_flag') == 0) ).cast('integer') )
both = both.withColumn('fatigue_new', ( (col('post_covid_fatigue_flag') == 1) & (col('fatigue_flag') == 0) ).cast('integer') )
both = both.withColumn('menorrhagia_new', ( (col('post_covid_menorrhagia_flag') == 1) & (col('menorrhagia_flag') == 0) ).cast('integer') )
both = both.withColumn('menstrual_issues_new', ( (col('post_covid_menstrual_issues_flag') == 1) & (col('menstrual_issues_flag') == 0) ).cast('integer') )
both = both.withColumn('mouth_ulcer_new', ( (col('post_covid_mouth_ulcer_flag') == 1) & (col('mouth_ulcer_flag') == 0) ).cast('integer') )
both = both.withColumn('muscle_spasm_new', ( (col('post_covid_muscle_spasm_flag') == 1) & (col('muscle_spasm_flag') == 0) ).cast('integer') )
both = both.withColumn('myalgia_new', ( (col('post_covid_myalgia_flag') == 1) & (col('myalgia_flag') == 0) ).cast('integer') )
both = both.withColumn('nasal_congest_new', ( (col('post_covid_nasal_congest_flag') == 1) & (col('nasal_congest_flag') == 0) ).cast('integer') )
both = both.withColumn('nausea_vomit_new', ( (col('post_covid_nausea_vomit_flag') == 1) & (col('nausea_vomit_flag') == 0) ).cast('integer') )
both = both.withColumn('other_brain_disord_new', ( (col('post_covid_other_brain_disord_flag') == 1) & (col('other_brain_disord_flag') == 0) ).cast('integer') )
both = both.withColumn('paresthesia_new', ( (col('post_covid_paresthesia_flag') == 1) & (col('paresthesia_flag') == 0) ).cast('integer') )
both = both.withColumn('petechia_new', ( (col('post_covid_petechia_flag') == 1) & (col('petechia_flag') == 0) ).cast('integer') )
both = both.withColumn('sputum_new', ( (col('post_covid_sputum_flag') == 1) & (col('sputum_flag') == 0) ).cast('integer') )
both = both.withColumn('polyuria_new', ( (col('post_covid_polyuria_flag') == 1) & (col('polyuria_flag') == 0) ).cast('integer') )
both = both.withColumn('rash_new', ( (col('post_covid_rash_flag') == 1) & (col('rash_flag') == 0) ).cast('integer') )
both = both.withColumn('reduce_libido_new', ( (col('post_covid_reduce_libido_flag') == 1) & (col('reduce_libido_flag') == 0) ).cast('integer') )
both = both.withColumn('red_eye_new', ( (col('post_covid_red_eye_flag') == 1) & (col('red_eye_flag') == 0) ).cast('integer') )
both = both.withColumn('sneezing_new', ( (col('post_covid_sneezing_flag') == 1) & (col('sneezing_flag') == 0) ).cast('integer') )
both = both.withColumn('sweating_new', ( (col('post_covid_sweating_flag') == 1) & (col('sweating_flag') == 0) ).cast('integer') )
both = both.withColumn('tinnitus_new', ( (col('post_covid_tinnitus_flag') == 1) & (col('tinnitus_flag') == 0) ).cast('integer') )


both = both.withColumn('total_new_symptoms',  col('anhedonia_new') + 
                                               col('anosmia_new') + 
                                               col('acid_reflux_new') + 
                                               col('anxiety_symp_new') + 
                                               col('appetite_loss_new') + 
                                               col('arrhythmia_new') + 
                                               col('weakness_new') + 
                                               col('bloating_new') + 
                                               col('bowel_incontinence_new') + 
                                               col('varicose_vein_new') + 
                                               col('chest_pain_new') + 
                                               col('chills_new') + 
                                               col('constipation_new') + 
                                               col('cough_new') + 
                                               col('depression_new') + 
                                               col('dermatographia_new') + 
                                               col('diarrhea_new') + 
                                               col('vertigo_new') + 
                                               col('dry_eye_new') + 
                                               col('dry_mouth_new') + 
                                               col('dysphagia_new') + 
                                               col('dyspnea_new') + 
                                               col('ejac_diffic_new') + 
                                               col('syncope_new') + 
                                               col('fever_new') + 
                                               col('gastritis_new') + 
                                               col('general_pain_new') + 
                                               col('hair_loss_new') + 
                                               col('headache_new') + 
                                               col('hemoptysis_new') + 
                                               col('insomnia_new') + 
                                               col('indigestion_new') + 
                                               col('joint_pain_new') + 
                                               col('limb_pain_new') + 
                                               col('low_temp_new') + 
                                               col('fatigue_new') + 
                                               col('menorrhagia_new') + 
                                               col('menstrual_issues_new') + 
                                               col('mouth_ulcer_new') + 
                                               col('muscle_spasm_new') + 
                                               col('myalgia_new') + 
                                               col('nasal_congest_new') + 
                                               col('nausea_vomit_new') + 
                                               col('other_brain_disord_new') + 
                                               col('paresthesia_new') + 
                                               col('petechia_new') + 
                                               col('sputum_new') + 
                                               col('polyuria_new') + 
                                               col('rash_new') + 
                                               col('reduce_libido_new') + 
                                               col('red_eye_new') + 
                                               col('sneezing_new') + 
                                               col('sweating_new') + 
                                               col('tinnitus_new'))



display(both)

df = both.toPandas()
df_pos = df[df['label'] == 1]
df_neg = df[df['label'] == 0]


plt.figure()
plt.xlabel('# of Symptoms')
plt.ylabel('# of Patients')
plt.title('New Post-COVID Symptom Count among B94.8 Patients, n=' + str(df_pos.shape[0]))
df_pos['total_new_symptoms'].hist(bins = 13, weights=np.ones_like(df_pos.index) / len(df_pos.index))

plt.figure()
plt.xlabel('# of Symptoms')
plt.ylabel('# of Patients')
plt.title('New Post-COVID Symptom Count among non-B94.8 Patients, n=' + str(df_neg.shape[0]))
df_neg['total_new_symptoms'].hist(bins = 14, weights=np.ones_like(df_neg.index) / len(df_neg.index))

print('B94.8 Patients: Median [IQR]')
print(df_pos['total_new_symptoms'].median(), '[', df_pos['total_new_symptoms'].quantile(0.25), ',', df_pos['total_new_symptoms'].quantile(0.75), ']')
print('non B94.8 Patients: Median [IQR]')
print(df_neg['total_new_symptoms'].median(), '[', df_neg['total_new_symptoms'].quantile(0.25), ',', df_neg['total_new_symptoms'].quantile(0.75), ']')
print('B94.8 Patients: Mean [St. Dev.]')
print(df_pos['total_new_symptoms'].mean(), '[', df_pos['total_new_symptoms'].std(), ']')
print('non B94.8 Patients: Mean [St. Dev.]')
print(df_neg['total_new_symptoms'].mean(), '[', df_neg['total_new_symptoms'].std(), ']')

# COMMAND ----------

# Save off patients that did not have B94.8 but did have long COVID symptoms.
pats_without_lc_icd_with_symptoms = df_neg[df_neg['total_new_symptoms'] >= 1][['person_id']]
spark.createDataFrame(pats_without_lc_icd_with_symptoms).write.mode("overwrite").saveAsTable('pos_cov_test_pred_long_cov_visit_v2.pats_without_lc_icd_with_symptoms')
display(pats_without_lc_icd_with_symptoms)
pats_without_lc_icd_with_symptoms.shape

# COMMAND ----------

