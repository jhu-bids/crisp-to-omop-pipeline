# Databricks notebook source
# MAGIC %md
# MAGIC ## Compare with previous datapayload
# MAGIC  I still do not see a table for 'crisp_covid_correction' on the new deployment for databricks and I do not believe what you have described full accounts for the issue. I am able to see COVID testing and results using the old definitions (which I do not believe have changed, but perhaps expanded...). Results appears to be limited to just those with an HSCRC encounter, which begs the question: did we get NEDSS testing results or not?
# MAGIC
# MAGIC ##Chris logic on hospitalized visit covid status: infectious desease flags inside that time window or fuzzied around the time window, that was considered the status for that hospital visit. But we may consider not to link the labs by the dates.
# MAGIC  
# MAGIC ##this is the place where Chris has access to : crisp_omop_deploy. in rit10-crisp-prod-dbw-1
# MAGIC
# MAGIC ##-- we dont create the proxy visit_occurrence_ids for the nedss test data anymorew, we null the visit_occurrence_id and
# MAGIC
# MAGIC The counts for people with 1+ test are much smaller than before. Perhaps you can test that against your definition and let us know if the data are there.
# MAGIC
# MAGIC  Also, I just detected a different issue: it seems geoid is now missing on the location table, which severely limits our ability to perform ecological research. Please restore this ASAP and let us know for some reason if that's not possible. We're otherwise unable to use the new data.

# COMMAND ----------

# MAGIC %sql
# MAGIC  select cdm_tbl,count (distinct source_code) as cnt from crisp_08sept2022.c2o_code_xwalk
# MAGIC  group by cdm_tbl
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC  select cdm_tbl, count (distinct source_code) as cnt from crisp_jan2022.c2o_code_xwalk
# MAGIC  group by cdm_tbl

# COMMAND ----------

# MAGIC %md
# MAGIC ##Notes for Yvette & Tanner
# MAGIC In 5_measurement cmd 13, it needs adjustment, especially row 5 and row 28 -- update the hash algorithm and null the visit_occurrence_id for the covid lab measurements from nedss data.
# MAGIC
# MAGIC Stop generating proxy visit_occurrence_ids for the records from nedss data.  -- if there is one, it is in the step 3 visit_occurrence script. Could doublecheck if time allows.
# MAGIC
# MAGIC for the creation of clean nedss dataset,
# MAGIC
# MAGIC steps:   
# MAGIC   1: persist the source file nedss_output
# MAGIC   2:add a new/seperate column called 'mapped_code'? could double check. 
# MAGIC   3. The logic to generate this new column: if the observationID we received is not in the exhaustive list of covid test loinc codes, we then use our corrections -- select ... from nedss_clean left join `correction table` on `source text column in nedss_clean` =  `correction table`.lab_name.
# MAGIC   4. use this nedss_clean table (with the newly added column) to generate the c2o_xwalk_table.
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select *,
# MAGIC -- add more columns above, all the nedss columns + mapped 
# MAGIC -- case when observationID not like '%-%' then corrected_code
# MAGIC -- case when observationID not in ('94500-6','94309-2','94558-4','94316-7','95209-3','94534-5','94559-2','94720-0','94533-7','95409-9','94565-9','94845-5','94531-1','94759-8','94502-2','94745-7','96119-3','95423-0') then corrected_code
# MAGIC case when observationID not in ('94500-6','94309-2','94558-4','94316-7','95209-3','94534-5','94559-2','94720-0','94533-7','95409-9','94565-9','94845-5','94531-1','94759-8','94502-2','94745-7','96119-3','95423-0','94505-5','95425-5','94500-6','95941-1','94314-2','94760-6') then corrected_code
# MAGIC else then observationID 
# MAGIC end as mapped_code 
# MAGIC from yc_test.viewCVLabs cvlab
# MAGIC left join yc_test.crisp_covid_correction map on cvlab.ObservationName = map.lab_name

# COMMAND ----------

# MAGIC %sql 
# MAGIC select distinct * from yc_test.viewCVLabs where observationID not in ('94500-6','94309-2','94558-4','94316-7','95209-3','94534-5','94559-2','94720-0','94533-7','95409-9','94565-9','94845-5','94531-1','94759-8','94502-2','94745-7','96119-3','95423-0','94505-5','95425-5','94500-6','95941-1','94314-2','94760-6')
# MAGIC -- consider to use regex.

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from yc_test.viewCVLabs where observationID not in '9+[0-9]-[0-9]'
# MAGIC
# MAGIC -- ('94500-6','94309-2','94558-4','94316-7','95209-3','94534-5','94559-2','94720-0','94533-7','95409-9','94565-9','94845-5','94531-1','94759-8','94502-2','94745-7','96119-3','95423-0','94505-5','95425-5','94500-6','95941-1','94314-2','94760-6')
# MAGIC -- consider to use regex.

# COMMAND ----------

# MAGIC %md
# MAGIC consider to add the date to the most recent crisp dataset.
# MAGIC Per Chris: There is a need to keep the old copies/versions of the CRISP COVID dataset. 

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select count(distinct Research_Patient_Key) from crisp_08sept2022.nedss_test_output_file

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct pe) from crisp_08sept2022.nedss_test_output_file

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct p.Research_Patient_Key) from crisp_08sept2022.patient_file p
# MAGIC join crisp_08sept2022.nedss_test_output_file n on p.Research_Patient_Key = n.Research_Patient_Key

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct person_id) from yc_test.measurement m
# MAGIC where m.measurement_concept_id in (757685,723476,706173,36661375,715272,586526,757678,36661376,586528,706161,706165,715260,706160,706158,706163,706177,706170,36031861,723459,723478,586515,706175,723474,36032419,723477,36661378)
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct m.person_id) from yc_test.measurement m
# MAGIC join yc_test.visit_occurrence v on m.visit_occurrence_id = v.visit_occurrence_id and m.measurement_concept_id in (757685,723476,706173,36661375,715272,586526,757678,36661376,586528,706161,706165,715260,706160,706158,706163,706177,706170,36031861,723459,723478,586515,706175,723474,36032419,723477,36661378)