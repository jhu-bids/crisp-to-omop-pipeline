-- Databricks notebook source
-- MAGIC %md
-- MAGIC # COVID RELATED OUTCOMES
-- MAGIC
-- MAGIC This workbook documents the denominators of interest in the OMOP projection of the CRISP COVID data. All current operational definitions should be applied here for:
-- MAGIC
-- MAGIC   1. All patients tested for active COVID infection **COMPLETE**
-- MAGIC   2. Patients with COVID infection **COMPLETE**
-- MAGIC   3. All patients with inpatient hospitalization **COMPLETE**
-- MAGIC   4. Patients with inpatient hospitalization coinciding with COVID infection **COMPLETE**
-- MAGIC   5. All deceased patients **COMPLETE**
-- MAGIC   6. Patients whose deaths coincided with COVID infection **COMPLETE**
-- MAGIC   7. Patients who were hospialized and whose deaths coincided with COVID infection **COMPLETE**
-- MAGIC   8. Patients with inpatient hospitalization who had mechanical ventilation **COMPLETE**
-- MAGIC   9. Patients with inpatient hospitalization who had mechanical ventilation coinciding with COVID infection **COMPLETE**
-- MAGIC   10. Patients with inpatient hospitalization who had mechanical ventilation coinciding with COVID infection and death **COMPLETE**

-- COMMAND ----------

-- DBTITLE 0,Definitions
-- MAGIC %md
-- MAGIC ## Definitions
-- MAGIC The components of the above definitions are operationalized as follows:
-- MAGIC
-- MAGIC   * Tested for COVID infection: 
-- MAGIC     * LOINC codes: ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') EXCLUDING ANTIBODY TESTS ('94507-1','94547-7','94562-6','94563-4','94761-4','94768-9','95125-1','95411-5','96603-6','99596-9','99597-7')
-- MAGIC     * ICD-10-CM codes: ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') EXCLUDING PERSONAL HISTORY ('Z86.16')
-- MAGIC   * Postive COVID infection: 
-- MAGIC     * LOINC: (above) where *value_source_value*='Positive' or *value_source_value*='Abnormal' or *value_source_value*='Detected' or *measurement_source_value* LIKE '%Positive' or *measurement_source_value* LIKE '%Abnormal' or *measurement_source_value* LIKE '%Detected'
-- MAGIC     * ICD-10-CM codes: (above) on either table: *crisp_sep2021.condition_occurrence* or *crisp_sep2021.observation*
-- MAGIC   * Inpatient hospitalization coinciding with COVID infection: 
-- MAGIC     * where *visit_source_value*='Inpatient' or *visit_source_value*='Inpatient with ED' in visit_occurrence table
-- MAGIC     * where ventilation is performed (defined below) in the absence of an inpatient marker (above)
-- MAGIC     * matching *encounter_id* with cov_positive test (by LOINC) or cov_positive dx (by ICD-10-CM)
-- MAGIC     * TBD: cov_positive by test or dx within some window of admission and/or discharge:
-- MAGIC       * prior to hosp: 14-days leading up to hospitalization --> hospitalized due to COVID
-- MAGIC       * after hosp: 7-days following discharge --> acquired COVID in hospital stay
-- MAGIC   * Ventilation coinciding with COVID infection: 
-- MAGIC     * ICD-10-PCS codes: ('5A1935Z','5A1945Z','5A1955Z') EXCLUDING CPAP,BIPAP AND NON-MECHANICAL VENTILATION ASSISTANCE ('5A19054','5A0955Z','5A0955A','5A09559','5A09558','5A09557','5A0945Z','5A0945B','5A0945A','5A09458','5A09457','5A0935Z','5A0935B','5A0935A','5A09359','5A09358','5A09357') 
-- MAGIC     * matching *encounter_id* with cov_positive_in_ip=1
-- MAGIC   * Death coinciding with COVID Infection:
-- MAGIC     * TBD:
-- MAGIC       * prior to dx/lx: 30-days leading up to hospitalization --> dx/lx findings prior to and associated with death
-- MAGIC       * after dx/lx: 30-days following death --> post mortem findings

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Counts of Components
-- MAGIC Each of the above definitions will also need to be cross tabulated against known patient race and ethnicity, though some subset at each level will have adequate completeness of demographic information. This will also inform data cleaning. Only records found on or after 3-1-2020 are considered valid for these estimates and records lacking the corresponding date information (i.e. NULL for *measurement_date, condition_start_date, observation_date, visit_start_date*) are ignored.
-- MAGIC
-- MAGIC We have evaluated counts of patients by race and ethnicity. We have no demographic information for a large portion of the starting denominator. This is presumably due to a subset of NEDSS person_ids being unlinkable to HSCRC or CRISP MPI, both of which have fairly reliable and complete demographic information.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Patient Demographics and Comorbidity

-- COMMAND ----------

-- DBTITLE 1,Counts by Demographics
SELECT COUNT(DISTINCT(t1.person_id)) AS in_demo,'total' AS race_source_value,'total' AS ethnicity_source_value 
FROM crisp_omop.person t1 
UNION ALL
SELECT COUNT(DISTINCT(t1.person_id)) AS in_demo,t1.race_source_value,t1.ethnicity_source_value 
FROM crisp_omop.person t1 
GROUP BY t1.race_source_value,t1.ethnicity_source_value
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## COVID Testing and Diagnosis

-- COMMAND ----------

-- DBTITLE 1,Patients Tested for COVID-Infection (cov_tested)
SELECT COUNT(DISTINCT(t1.person_id)) AS cov_tested,'total' AS race_source_value,'total' AS ethnicity_sourc_value 
FROM crisp_omop.measurement t1 
LEFT JOIN omop_vocab_20220204.concept t3 ON t3.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' 
AND t3.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
UNION ALL
SELECT COUNT(DISTINCT(t1.person_id)) AS cov_tested,t2.race_source_value,t2.ethnicity_source_value 
FROM crisp_omop.measurement t1 
LEFT JOIN crisp_omop.person t2 ON t2.person_id=t1.person_id 
LEFT JOIN omop_vocab_20220204.concept t3 ON t3.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' 
AND t3.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t2.race_source_value,t2.ethnicity_source_value
;


-- COMMAND ----------

-- DBTITLE 1,Patients with COVID-Positive Tests (cov_positive)
SELECT COUNT(DISTINCT(t1.person_id)) AS cov_lx,'total' AS race_source_value,'total' AS ethnicity_source_value 
FROM crisp_omop.measurement t1 
LEFT JOIN omop_vocab_20220204.concept t3 ON t3.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' 
AND t3.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t1.measurement_source_value LIKE '%Positive' OR t1.measurement_source_value LIKE '%Abnormal' OR t1.measurement_source_value LIKE '%Detected' OR t1.value_source_value='Positive' OR t1.value_source_value='Abnormal' OR t1.value_source_value='Detected') 
UNION ALL
SELECT COUNT(DISTINCT(t1.person_id)) AS cov_lx,t2.race_source_value,t2.ethnicity_source_value 
FROM crisp_omop.measurement t1 
LEFT JOIN crisp_omop.person t2 ON t2.person_id=t1.person_id 
LEFT JOIN omop_vocab_20220204.concept t3 ON t3.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' 
AND t3.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t1.measurement_source_value LIKE '%Positive' OR t1.measurement_source_value LIKE '%Abnormal' OR t1.measurement_source_value LIKE '%Detected' OR t1.value_source_value='Positive' OR t1.value_source_value='Abnormal' OR t1.value_source_value='Detected') 
GROUP BY t2.race_source_value,t2.ethnicity_source_value
;

-- COMMAND ----------

-- DBTITLE 1,Patients with COVID-Diagnoses (cov_positive)
SELECT COUNT(DISTINCT(t1.person_id)) AS cov_dx, 'condition' AS source,'total' AS race_source_value,'total' AS ethnicity_source_value 
FROM crisp_omop.condition_occurrence_domain_map t1 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01'
AND t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
UNION ALL 
SELECT COUNT(DISTINCT(t3.person_id)) AS cov_dx,'observation' AS source,'total' AS race_source_value,'total' AS ethnicity_source_value 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01'
AND t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
UNION ALL 
SELECT COUNT(DISTINCT(t1.person_id)) AS cov_dx, 'condition' AS source,t4.race_source_value,t4.ethnicity_source_value 
FROM crisp_omop.condition_occurrence_domain_map t1 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
LEFT JOIN crisp_omop.person t4 ON t4.person_id=t1.person_id 
WHERE t1.condition_start_date>='2020-03-01'
AND t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
GROUP BY t4.race_source_value,t4.ethnicity_source_value
UNION ALL 
SELECT COUNT(DISTINCT(t3.person_id)) AS cov_dx,'observation' AS source,t4.race_source_value,t4.ethnicity_source_value 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
LEFT JOIN crisp_omop.person t4 ON t4.person_id=t3.person_id 
WHERE t3.observation_date>='2020-03-01'
AND t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
GROUP BY t4.race_source_value,t4.ethnicity_source_value
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Hospitalization, Procedures and Death

-- COMMAND ----------

-- DBTITLE 1,Patients with Inpatient Hospitalization (hosp)
SELECT COUNT(DISTINCT(t1.person_id)) AS has_ip,'total' AS race_source_value,'total' AS ethnicity_source_value 
FROM crisp_omop.visit_occurrence t1 
WHERE t1.visit_start_date>='2020-03-01' 
AND (t1.visit_source_value='Inpatient' OR t1.visit_source_value='Inpatient with ED') 
UNION ALL 
SELECT COUNT(DISTINCT(t1.person_id)) AS has_ip,t2.race_source_value,t2.ethnicity_source_value 
FROM crisp_omop.visit_occurrence t1 
LEFT JOIN crisp_omop.person t2 ON t2.person_id=t1.person_id 
WHERE t1.visit_start_date>='2020-03-01' 
AND (t1.visit_source_value='Inpatient' OR t1.visit_source_value='Inpatient with ED') 
GROUP BY t2.race_source_value,t2.ethnicity_source_value
;

-- COMMAND ----------

-- DBTITLE 1,Patients with Ventilation (vent)
SELECT COUNT(DISTINCT(t1.person_id)) AS has_vent,'total' AS race_source_value,'total' AS ethnicity_source_value 
FROM crisp_omop.procedure_occurrence t1 
WHERE t1.procedure_date>='2020-03-01' 
AND t1.procedure_source_value IN ('5A1935Z','5A1945Z','5A1955Z')
UNION ALL 
SELECT COUNT(DISTINCT(t1.person_id)) AS has_vent,t2.race_source_value,t2.ethnicity_source_value 
FROM crisp_omop.procedure_occurrence t1 
LEFT JOIN crisp_omop.person t2 ON t2.person_id=t1.person_id
WHERE t1.procedure_date>='2020-03-01' 
AND t1.procedure_source_value IN ('5A1935Z','5A1945Z','5A1955Z')
GROUP BY t2.race_source_value,t2.ethnicity_source_value
;

-- COMMAND ----------

-- DBTITLE 1,Deceased Patients (dead)
SELECT COUNT(DISTINCT(t1.person_id)) AS is_dead,'total' AS race_source_value,'total' AS ethnicity_source_value 
FROM crisp_omop.death t1 
WHERE t1.death_date>='2020-03-01'
UNION ALL
SELECT COUNT(DISTINCT(t1.person_id)) AS is_dead,t2.race_source_value,t2.ethnicity_source_value 
FROM crisp_omop.death t1 
LEFT JOIN crisp_omop.person t2 ON t2.person_id=t1.person_id
WHERE t1.death_date>='2020-03-01'
GROUP BY t2.race_source_value,t2.ethnicity_source_value
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Creating Lookup Tables

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## COVID Denominators

-- COMMAND ----------

-- DBTITLE 1,cov_positive and cov_tested
drop table temp1;
create table temp1 
(
person_id int,
cov_positive int
);
INSERT INTO temp1 
SELECT t1.person_id, 
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
THEN 1 ELSE 0 END AS cov_positive 
FROM crisp_omop.condition_occurrence_domain_map t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01' 
GROUP BY t1.person_id,t2.concept_code 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' 
GROUP BY t3.person_id,t2.concept_code 
UNION ALL
SELECT t4.person_id,1 as cov_positive 
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
WHERE t4.measurement_date>='2020-03-01'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1
;
 
drop table cov_positive;
create table cov_positive 
(
person_id int,
cov_positive int
);
INSERT INTO cov_positive 
SELECT person_id,max(cov_positive) AS cov_positive FROM temp1 WHERE cov_positive=1 GROUP BY person_id;
 
drop table temp1;
create table temp1 
(
person_id int,
LOINC string,
cov_tested int
);
INSERT INTO temp1 
SELECT t1.person_id,t2.concept_code AS LOINC,1 AS cov_tested 
FROM crisp_omop.measurement t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' 
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t1.person_id,t2.concept_code
;
 
drop table cov_tested;
create table cov_tested 
(
person_id int,
cov_tested int
);
INSERT INTO cov_tested 
select person_id, max(cov_tested) as cov_tested from temp1 group by person_id 
union all 
select person_id,1 as cov_tested from cov_positive where cov_positive=1
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Unconditional Outcomes

-- COMMAND ----------

-- DBTITLE 1,hosp, vent, dead
DROP TABLE hosp;
CREATE TABLE hosp
(
person_id int,
has_ip int
);
INSERT INTO hosp
SELECT DISTINCT(t1.person_id) AS person_id,1 AS has_ip 
FROM crisp_omop.visit_occurrence t1 
WHERE t1.visit_start_date>='2020-03-01' 
AND (t1.visit_source_value='Inpatient' OR t1.visit_source_value='Inpatient with ED') 
;

DROP TABLE vent;
CREATE TABLE vent 
(
person_id int,
has_vent int
);
INSERT INTO vent 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS has_vent 
FROM crisp_omop.procedure_occurrence t1 
WHERE t1.procedure_date>='2020-03-01' 
AND t1.procedure_source_value IN ('5A1935Z','5A1945Z','5A1955Z')
;

DROP TABLE dead;
CREATE TABLE dead
(
person_id int,
is_dead int
);
INSERT INTO dead 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS is_dead 
FROM crisp_omop.death t1 
WHERE t1.death_date>='2020-03-01'
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Outcomes Coinciding with COVID Infection

-- COMMAND ----------

-- DBTITLE 1,Hospitalization Coinciding with COVID Infection
-- MAGIC %md
-- MAGIC We have defined inpatient hospitalization coinciding with COVID infection as instances where COVID diagnoses or positive tests are linked to inpatient hospital stays by encounter_id (visit_occurrence_id) or by the date interval recorded for the positive observation or measurement.

-- COMMAND ----------

-- DBTITLE 1,hosp_cov
--first identify positive individuals and any encounter where they met criteria
drop table temp1;
create table temp1 
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO temp1 
SELECT t1.person_id, 
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
THEN 1 ELSE 0 END AS cov_positive, 
t1.condition_start_date as start_date, t1.visit_occurrence_id as encounter_id 
FROM crisp_omop.condition_occurrence_domain_map t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01' 
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' 
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;
 
drop table cov_positive_date;
create table cov_positive_date 
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_positive_date 
SELECT person_id,max(cov_positive) AS cov_positive,start_date,encounter_id FROM temp1 WHERE cov_positive=1 GROUP BY person_id,encounter_id,start_date;

--select * from cov_positive_date limit 10;

--now identify inpatient encounters, select among them for cov_positive by encounter_id or date overlap
drop table hosp_enc;
create table hosp_enc
(
person_id int,
has_ip int,
encounter_id int,
ip_start_date date,
ip_end_date date,
cov_positive int,
cov_start_date date
);
INSERT INTO hosp_enc 
SELECT t1.person_id AS person_id,1 AS has_ip, 
t1.visit_occurrence_id as encounter_id,t1.visit_start_date as ip_start_date,t1.visit_end_date as ip_end_date, t2.cov_positive,t2.start_date as cov_start_date 
FROM crisp_omop.visit_occurrence t1 
LEFT JOIN cov_positive_date t2 ON t2.encounter_id=t1.visit_occurrence_id 
WHERE t1.visit_start_date>='2020-03-01' 
AND (t1.visit_source_value='Inpatient' OR t1.visit_source_value='Inpatient with ED') 
AND (t2.cov_positive=1)--this limits obs to just cov_positive encounter_ids, NOT by date
;
--select * from hosp_enc limit 10;

drop table temp1;--necessary because of testing that was done outside of hospitalization and had no linkage with encounter_id
create table temp1
(
person_id int,
has_ip int,
encounter_id int,
ip_start_date date,
ip_end_date date,
cov_positive int,
cov_start_date date,
cov_positive_in_ip_date int
);
INSERT INTO temp1
SELECT t1.person_id AS person_id,1 AS has_ip,
t1.visit_occurrence_id as encounter_id,t1.visit_start_date as ip_start_date,t1.visit_end_date as ip_end_date,t2.cov_positive as cov_positive,t2.start_date as cov_start_date,
case when t2.start_date is null then 0 
when t2.start_date>=date_sub(t1.visit_start_date, 14) AND t2.start_date<=date_add(t1.visit_end_date, 7) then 1 else 0 
end as cov_positive_in_ip_date 
FROM crisp_omop.visit_occurrence t1 
LEFT JOIN cov_positive_date t2 ON t2.person_id=t1.person_id --joins all positive test observations to date ranges for ip encounters
WHERE t1.visit_start_date>='2020-03-01' 
AND (t1.visit_source_value='Inpatient' OR t1.visit_source_value='Inpatient with ED') 
AND (t2.cov_positive=1)
;

--select * from temp1 limit 100;--check for positives within 7 days of admission or discharge

drop table hosp_date;
create table hosp_date
(
person_id int,
has_ip int,
encounter_id int,
ip_start_date date,
ip_end_date date,
cov_positive int,
cov_start_date date,
cov_positive_in_ip_date int,
death_date date,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int
);
insert into hosp_date 
select t1.*,t2.death_date,
case when t2.death_date is null then 0 
when t2.death_date>=t1.ip_start_date and t2.death_date<=date_add(t1.ip_end_date,30) then 1 
else 0 end as cov_positive_in_ip_dead,
case when t3.procedure_source_value IN ('5A1935Z','5A1945Z','5A1955Z') and t1.cov_positive=1 then 1 else 0 end as cov_positive_in_ip_vent
from temp1 t1
left join crisp_omop.death t2 on t2.person_id=t1.person_id 
left join crisp_omop.procedure_occurrence t3 on t3.visit_occurrence_id=t1.encounter_id
where cov_positive_in_ip_date=1;
;
--select * from hosp_date limit 100;

--union enc and date
drop table temp1;
create table temp1
(
person_id int,
cov_positive_in_ip_enc int,
cov_positive_in_ip_date int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int
);
insert into temp1
select person_id, max(cov_positive) as cov_positive_in_ip_enc,0 as cov_positive_in_ip_date,max(cov_positive) as cov_positive_in_ip_any,0 as cov_positive_in_ip_dead,0 as cov_positive_in_ip_vent 
from hosp_enc 
group by person_id 
union all
select person_id,0 as cov_positive_in_ip_enc,max(cov_positive_in_ip_date) as cov_positive_in_ip_date,max(cov_positive_in_ip_date) as cov_positive_in_ip_any,max(cov_positive_in_ip_dead) as cov_positive_in_ip_dead, max(cov_positive_in_ip_vent) as cov_positive_in_ip_vent 
from hosp_date 
group by person_id
;

--now roll up on max cov_pos_in_ip_date to patient level
drop table hosp_cov;
create table hosp_cov
(
person_id int,
cov_positive_in_ip_enc int,
cov_positive_in_ip_date int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int
);
insert into hosp_cov
select person_id,max(cov_positive_in_ip_enc) as cov_positive_in_ip_enc,max(cov_positive_in_ip_date) as cov_positive_in_ip_date,max(cov_positive_in_ip_date) as cov_positive_in_ip_any,max(cov_positive_in_ip_dead) as cov_positive_in_ip_dead,max(cov_positive_in_ip_vent) as cov_positive_in_ip_vent 
from temp1 
group by person_id
;


select * from hosp_cov limit 100;

-- COMMAND ----------

-- DBTITLE 1,Death Coinciding with COVID Infection
-- MAGIC %md
-- MAGIC We have defined death coinciding with COVID infection as instances where the date of death occurs within 30 days of a COVID positive test or date of diagnosis being recorded. Because it is not clear whether the dates of diagnosis and testing are always recorded prior to a person's recorded death, we also assume any recorded positive instance of COVID infection on a date 30 daysafter death is indicative of death coinciding with COVID infection.

-- COMMAND ----------

-- DBTITLE 1,dead_cov
drop table temp1;
create table temp1
(
person_id int,
cov_start_date date,
death_date date,
cov_positive_dead int
);
insert into temp1 
select t1.person_id as person_id,t1.start_date as cov_start_date,t2.death_date as death_date,
case when t2.death_date is null then 0 
when t2.death_date>=date_sub(t1.start_date,30) and t2.death_date<=date_add(t1.start_date,30) then 1 --patient dies w/in 30days of cov_positive
else 0 end as cov_positive_dead 
from cov_positive_date t1 
left join crisp_omop.death t2 on t1.person_id=t2.person_id
;

drop table dead_cov;
create table dead_cov
(
person_id int,
cov_positive_dead int 
);
insert into dead_cov 
select person_id,cov_positive_dead 
from temp1 
where cov_positive_dead=1
;

select count(distinct(person_id)),cov_positive_dead from dead_cov group by cov_positive_dead;
select * from dead_cov limit 100;

-- COMMAND ----------

-- DBTITLE 1,Combined with Demographics
DROP TABLE cov_patient;
CREATE TABLE cov_patient
(
person_id int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
gender_source_value varchar(50),
year_of_birth int,
cov_tested int,
cov_positive int,
has_ip int,
has_vent int,
is_dead int,
cov_positive_dead int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int
);

INSERT INTO cov_patient
SELECT t1.person_id AS person_id,t1.race_source_value AS race_source_value,t1.ethnicity_source_value AS ethnicity_source_value,t1.gender_source_value AS gender_source_value,t1.year_of_birth AS year_of_birth,
t2.cov_tested,t3.cov_positive,t4.has_ip,t5.has_vent,t6.is_dead,t8.cov_positive_dead,t7.cov_positive_in_ip_any,t7.cov_positive_in_ip_dead,t7.cov_positive_in_ip_vent  
FROM crisp_omop.person t1 
FULL OUTER JOIN cov_tested t2 ON t2.person_id=t1.person_id 
FULL OUTER JOIN cov_positive t3 ON t3.person_id=t1.person_id 
FULL OUTER JOIN hosp t4 ON t4.person_id=t1.person_id 
FULL OUTER JOIN vent t5 ON t5.person_id=t1.person_id 
FULL OUTER JOIN dead t6 ON t6.person_id=t1.person_id 
FULL OUTER JOIN hosp_cov t7 ON t7.person_id=t1.person_id 
FULL OUTER JOIN dead_cov t8 ON t8.person_id=t1.person_id
;

UPDATE cov_patient 
SET race_source_value="MISSING" WHERE race_source_value IS NULL;

UPDATE cov_patient 
SET ethnicity_source_value="MISSING" WHERE ethnicity_source_value IS NULL;

UPDATE cov_patient 
SET gender_source_value="MISSING" WHERE gender_source_value IS NULL;

UPDATE cov_patient 
SET cov_tested=0 WHERE cov_tested IS NULL;

UPDATE cov_patient 
SET cov_positive=0 WHERE cov_positive IS NULL;

UPDATE cov_patient 
SET has_ip=0 WHERE has_ip IS NULL;

UPDATE cov_patient 
SET has_vent=0 WHERE has_vent IS NULL;

UPDATE cov_patient 
SET is_dead=0 WHERE is_dead IS NULL;

UPDATE cov_patient 
SET cov_positive_dead=0 WHERE cov_positive_dead IS NULL;

UPDATE cov_patient 
SET cov_positive_in_ip_any=0 WHERE cov_positive_in_ip_any IS NULL;

UPDATE cov_patient 
SET cov_positive_in_ip_dead=0 WHERE cov_positive_in_ip_dead IS NULL;

UPDATE cov_patient 
SET cov_positive_in_ip_vent=0 WHERE cov_positive_in_ip_vent IS NULL;

CREATE TABLE cov_patient2
(
person_id int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
gender_source_value varchar(50),
year_of_birth int,
cov_tested int,
cov_positive int,
has_ip int,
has_vent int,
is_dead int,
cov_positive_dead int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int
);
INSERT INTO cov_patient2
SELECT distinct(person_id) AS person_id,race_source_value,ethnicity_source_value,gender_source_value,year_of_birth,
cov_tested,cov_positive,has_ip,has_vent,is_dead,cov_positive_dead,cov_positive_in_ip_any,cov_positive_in_ip_dead,cov_positive_in_ip_vent 
FROM cov_patient 
;

DROP TABLE cov_patient;
CREATE TABLE cov_patient
(
person_id int,
race_source_value varchar(50),
ethnicity_source_value varchar(50),
gender_source_value varchar(50),
year_of_birth int,
cov_tested int,
cov_positive int,
has_ip int,
has_vent int,
is_dead int,
cov_positive_dead int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int
);
INSERT INTO cov_patient 
SELECT * FROM cov_patient2;
DROP TABLE cov_patient2;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Counts of Outcomes

-- COMMAND ----------

-- DBTITLE 1,Load R Libraries, Functions, Data
-- MAGIC %r
-- MAGIC install.packages('eulerr')
-- MAGIC install.packages('knitr')
-- MAGIC #libraries----
-- MAGIC library(eulerr)
-- MAGIC library(SparkR)
-- MAGIC library(tidyr)
-- MAGIC library(stringr)
-- MAGIC library(knitr)
-- MAGIC #custom functions----
-- MAGIC run_prop<-function(x,by,bin=T,prop=F,sum="col"){#assumes binary variable where second class is the target
-- MAGIC   if(prop==F&bin==T){
-- MAGIC     t<-table(x,by)
-- MAGIC     if(sum=="col"){
-- MAGIC       p<-round(100*prop.table(t,2),1)
-- MAGIC     }
-- MAGIC     if(sum=="row"){
-- MAGIC       p<-round(100*prop.table(t,1),1)
-- MAGIC     }
-- MAGIC     outs<-NULL
-- MAGIC     i<-1
-- MAGIC     while(i<=ncol(t)){
-- MAGIC       if(dim(t)[1]<2){
-- MAGIC         if(rownames(t)[1]=="0"){
-- MAGIC           out<-"0 (0%)"
-- MAGIC         }
-- MAGIC         if(rownames(t)[1]=="1"){
-- MAGIC           out<-paste0(prettyNum(t[i],big.mark=",",big.interval=3L)," (",p[i],"%)")
-- MAGIC         }
-- MAGIC         }else{
-- MAGIC         out<-paste0(prettyNum(t[2,i],big.mark=",",big.interval=3L)," (",p[2,i],"%)")
-- MAGIC       }
-- MAGIC       outs<-c(outs,out)
-- MAGIC       i<-i+1
-- MAGIC     }
-- MAGIC     names(outs)<-colnames(p)
-- MAGIC   }
-- MAGIC   if(prop==T&bin==T){
-- MAGIC     t<-table(x,by)
-- MAGIC     p<-round(100*prop.table(t,2),1)
-- MAGIC     outs<-NULL
-- MAGIC     i<-1
-- MAGIC     while(i<=ncol(t)){
-- MAGIC       outs<-c(outs,p[2,i])
-- MAGIC       i<-i+1
-- MAGIC     }
-- MAGIC     names(outs)<-colnames(p)
-- MAGIC   }
-- MAGIC   if(bin==F){#returns a matrix
-- MAGIC     t<-table(x,by)
-- MAGIC     if(sum=="col"){
-- MAGIC       p<-round(100*prop.table(t,2),1)
-- MAGIC     }
-- MAGIC     if(sum=="row"){
-- MAGIC       p<-round(100*prop.table(t,1),1)
-- MAGIC     }
-- MAGIC     i<-1
-- MAGIC     outs<-NULL
-- MAGIC     while(i<=ncol(t)){
-- MAGIC       out<-c(paste0(prettyNum(t[,i],big.mark=",",big.interval=3L)," (",p[,i],"%)"))
-- MAGIC       outs<-cbind(outs,out)
-- MAGIC       i<-i+1
-- MAGIC     }
-- MAGIC     colnames(outs)<-colnames(p)
-- MAGIC     rownames(outs)<-rownames(p)
-- MAGIC   }
-- MAGIC   outs
-- MAGIC }
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Check Data
-- MAGIC %r
-- MAGIC #data----
-- MAGIC d1<-SparkR::sql("SELECT * FROM cov_patient;")
-- MAGIC library(SparkR)
-- MAGIC d1<-as.data.frame(d1)
-- MAGIC d1$race_source_value<-ifelse(d1$ethnicity_source_value=="HISPANIC","HISPANIC",
-- MAGIC                                ifelse(d1$race_source_value=="AMERICAN INDIAN OR ALASKAN NATIVE"|
-- MAGIC                                       d1$race_source_value=="OTHER"|
-- MAGIC                                       d1$race_source_value=="TWO OR MORE RACES"|
-- MAGIC                                       d1$race_source_value=="NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER"|
-- MAGIC                                       d1$race_source_value=="MISSING","OTHER_UNKNOWN",d1$race_source_value))
-- MAGIC d1<-d1[!names(d1) %in% c("ethnicity_source_value"),]
-- MAGIC head(d1)

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Unconditional Counts of Outcomes
-- MAGIC It is very important to note that the conditionality of markers in this analysis. When we refer to a patient as having both *cov_positive*=1 and *has_ip*=1 this does not reflect that the hospitalization experienced by the patient coincided with COVID-19 infection or due to SARS. This is true for patients who died (*is_dead*) and ventilated (*has_vent*). We are iteratively adding to this patient level record, markers that do have conditional dependency, such as *cov_positive_in_ip_any* which reflects the presence of a positive COVID test or diagnosis occurring during, just before or just after a hospital stay. See the above definitions for more details.
-- MAGIC
-- MAGIC Interpretation of these counts requires caution.

-- COMMAND ----------

-- DBTITLE 1,Patient Counts
-- MAGIC %r
-- MAGIC freq<-SparkR::sql("SELECT COUNT(DISTINCT(person_id)) AS COUNT,race_source_value,ethnicity_source_value,cov_tested,cov_positive,has_ip,has_vent,is_dead
-- MAGIC FROM cov_patient 
-- MAGIC GROUP BY race_source_value,ethnicity_source_value,cov_tested,cov_positive,has_ip,has_vent,is_dead
-- MAGIC ;")
-- MAGIC library(SparkR)
-- MAGIC freq<-as.data.frame(freq)
-- MAGIC freq$COUNT<-as.numeric(freq$COUNT)
-- MAGIC freq$race_source_value<-ifelse(freq$ethnicity_source_value=="HISPANIC","HISPANIC",
-- MAGIC                                ifelse(freq$race_source_value=="AMERICAN INDIAN OR ALASKAN NATIVE"|
-- MAGIC                                       freq$race_source_value=="OTHER"|
-- MAGIC                                       freq$race_source_value=="TWO OR MORE RACES"|
-- MAGIC                                       freq$race_source_value=="NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER"|
-- MAGIC                                       freq$race_source_value=="MISSING","OTHER_UNKNOWN",freq$race_source_value))
-- MAGIC freq<-aggregate(data=freq,COUNT~race_source_value+cov_tested+cov_positive+has_ip+has_vent+is_dead,FUN="sum")
-- MAGIC freq

-- COMMAND ----------

-- DBTITLE 1,Outcomes by Race
-- MAGIC %r
-- MAGIC s<-data.frame(race=names(summary(as.factor(d1$race_source_value))),total=summary(as.factor(d1$race_source_value)))
-- MAGIC rownames(s)<-NULL
-- MAGIC
-- MAGIC #include both tested and non tested persons
-- MAGIC a<-run_prop(x=d1$race_source_value,by=ifelse(d1$cov_tested==1,"tested","not_tested"),bin=F)
-- MAGIC a<-data.frame(race=rownames(a),not_tested=a[,1],tested=a[,2])
-- MAGIC rownames(a)<-NULL
-- MAGIC
-- MAGIC b<-run_prop(x=d1$race_source_value,by=ifelse(d1$cov_positive==1,"positive","negative_unknown"),bin=F)
-- MAGIC b<-data.frame(race=rownames(b),positive=b[,"positive"])
-- MAGIC rownames(b)<-NULL
-- MAGIC
-- MAGIC c<-run_prop(x=d1[d1$cov_positive==1,]$race_source_value,by=ifelse(d1[d1$cov_positive==1,]$has_ip==1,"has_ip","no_ip"),bin=F)
-- MAGIC c<-data.frame(race=rownames(c),pos_has_ip=c[,"has_ip"])
-- MAGIC rownames(c)<-NULL
-- MAGIC
-- MAGIC #d<-run_prop(x=d1[d1$cov_positive==1&d1$has_ip==1,]$race_source_value,by=ifelse(d1[d1$cov_positive==1&d1$has_ip==1,]$has_vent==1,"has_vent","no_vent"),bin=F)
-- MAGIC #d<-data.frame(race=rownames(d),pos_has_ip_vent=d[,"has_vent"])
-- MAGIC #rownames(d)<-NULL
-- MAGIC
-- MAGIC e<-run_prop(x=d1[d1$cov_positive==1&d1$has_ip==1,]$race_source_value,by=ifelse(d1[d1$cov_positive==1&d1$has_ip==1,]$is_dead==1,"is_dead","not_dead"),bin=F)
-- MAGIC e<-data.frame(race=rownames(e),pos_has_ip_dead=e[,"is_dead"])
-- MAGIC rownames(e)<-NULL
-- MAGIC
-- MAGIC out<-merge(s,a,by="race")
-- MAGIC out<-merge(out,b,by="race")
-- MAGIC out<-merge(out,c,by="race")
-- MAGIC #out<-merge(out,d,by="race")
-- MAGIC out<-merge(out,e,by="race")
-- MAGIC out<-rbind(out,c("total",
-- MAGIC                  nrow(d1),
-- MAGIC                  nrow(d1)-sum(d1$cov_tested),
-- MAGIC                  sum(d1$cov_tested),
-- MAGIC                  sum(d1$cov_positive),
-- MAGIC                  sum(d1[d1$cov_positive==1,]$has_ip),
-- MAGIC #                 sum(d1[d1$cov_positive==1&d1$has_ip==1,]$has_vent),
-- MAGIC                  sum(d1[d1$cov_positive==1&d1$has_ip==1,]$is_dead)
-- MAGIC                 ))
-- MAGIC kable(out,"simple")

-- COMMAND ----------

SELECT COUNT(DISTINCT(person_id)) AS COUNT,
CASE WHEN ethnicity_source_value='HISPANIC' THEN 'HISPANIC' 
WHEN race_source_value='WHITE' THEN 'WHITE' 
WHEN race_source_value='BLACK OR AFRICAN AMERICAN' THEN 'AFRICAN_AMERICAN' 
WHEN race_source_value='ASIAN' THEN 'ASIAN' ELSE 'OTHER_UNKNOWN' END AS race,
cov_tested,cov_positive,has_ip,has_vent,is_dead 
FROM cov_patient 
GROUP BY race,cov_tested,cov_positive,has_ip,has_vent,is_dead 
HAVING COUNT>10 
ORDER BY COUNT DESC 
;

-- COMMAND ----------

-- DBTITLE 1,Outcomes by Ethnicity
-- MAGIC %r
-- MAGIC s<-data.frame(ethnicity=names(summary(as.factor(d1$ethnicity_source_value))),total=summary(as.factor(d1$ethnicity_source_value)))
-- MAGIC rownames(s)<-NULL
-- MAGIC
-- MAGIC #include both tested and non tested persons
-- MAGIC a<-run_prop(x=d1$ethnicity_source_value,by=ifelse(d1$cov_tested==1,"tested","not_tested"),bin=F)
-- MAGIC a<-data.frame(ethnicity=rownames(a),not_tested=a[,1],tested=a[,2])
-- MAGIC rownames(a)<-NULL
-- MAGIC
-- MAGIC b<-run_prop(x=d1$ethnicity_source_value,by=ifelse(d1$cov_positive==1,"positive","negative_unknown"),bin=F)
-- MAGIC b<-data.frame(ethnicity=rownames(b),positive=b[,"positive"])
-- MAGIC rownames(b)<-NULL
-- MAGIC
-- MAGIC c<-run_prop(x=d1[d1$cov_positive==1,]$ethnicity_source_value,by=ifelse(d1[d1$cov_positive==1,]$has_ip==1,"has_ip","no_ip"),bin=F)
-- MAGIC c<-data.frame(ethnicity=rownames(c),pos_has_ip=c[,"has_ip"])
-- MAGIC rownames(c)<-NULL
-- MAGIC
-- MAGIC #d<-run_prop(x=d1[d1$cov_positive==1&d1$has_ip==1,]$ethnicity_source_value,by=ifelse(d1[d1$cov_positive==1&d1$has_ip==1,]$has_vent==1,"has_vent","no_vent"),bin=F)
-- MAGIC #d<-data.frame(ethnicity=rownames(d),pos_has_ip_vent=d[,"has_vent"])
-- MAGIC #rownames(d)<-NULL
-- MAGIC
-- MAGIC e<-run_prop(x=d1[d1$cov_positive==1&d1$has_ip==1,]$ethnicity_source_value,by=ifelse(d1[d1$cov_positive==1&d1$has_ip==1,]$is_dead==1,"is_dead","not_dead"),bin=F)
-- MAGIC e<-data.frame(ethnicity=rownames(e),pos_has_ip_dead=e[,"is_dead"])
-- MAGIC rownames(e)<-NULL
-- MAGIC
-- MAGIC out<-merge(s,a,by="ethnicity")
-- MAGIC out<-merge(out,b,by="ethnicity")
-- MAGIC out<-merge(out,c,by="ethnicity")
-- MAGIC #out<-merge(out,d,by="ethnicity")
-- MAGIC out<-merge(out,e,by="ethnicity")
-- MAGIC out<-rbind(out,c("total",
-- MAGIC                  nrow(d1),
-- MAGIC                  nrow(d1)-sum(d1$cov_tested),
-- MAGIC                  sum(d1$cov_tested),
-- MAGIC                  sum(d1$cov_positive),
-- MAGIC                  sum(d1[d1$cov_positive==1,]$has_ip),
-- MAGIC #                 sum(d1[d1$cov_positive==1&d1$has_ip==1,]$has_vent),
-- MAGIC                  sum(d1[d1$cov_positive==1&d1$has_ip==1,]$is_dead)
-- MAGIC                 ))
-- MAGIC out

-- COMMAND ----------

-- DBTITLE 1,Euler Outcome Denominators
-- MAGIC %r
-- MAGIC #freq2<-aggregate(data=freq,COUNT~cov_tested+cov_positive+has_ip+has_vent+is_dead,FUN="sum")
-- MAGIC freq2<-aggregate(data=freq,COUNT~cov_tested+cov_positive+has_ip+has_vent+is_dead,FUN="sum")
-- MAGIC freq2$cov_tested<-ifelse(freq2$cov_tested==1,"cov_tested","NA")
-- MAGIC freq2$cov_positive<-ifelse(freq2$cov_positive==1,"cov_positive","NA")
-- MAGIC freq2$has_ip<-ifelse(freq2$has_ip==1,"has_ip","NA")
-- MAGIC freq2$has_vent<-ifelse(freq2$has_vent==1,"has_vent","NA")
-- MAGIC freq2$is_dead<-ifelse(freq2$is_dead==1,"is_dead","NA")
-- MAGIC freq2$text<-paste0(freq2$cov_tested,"&",freq2$cov_positive,"&",freq2$has_ip,"&",freq2$has_vent,"&",freq2$is_dead)
-- MAGIC #freq2$text<-paste0(freq2$cov_tested,"&",freq2$cov_positive,"&",freq2$has_ip,"&",freq2$has_vent)
-- MAGIC freq2$text<-str_replace(freq2$text,"&NA&","&")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"NA&","")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"&NA","")
-- MAGIC head(freq2,20)
-- MAGIC
-- MAGIC ex<-freq2$COUNT
-- MAGIC names(ex)<-freq2$text
-- MAGIC ex
-- MAGIC fit<-euler(ex[names(ex)!="NA"])
-- MAGIC set.seed(1234)
-- MAGIC plot(fit,quantities=T,legend=T)

-- COMMAND ----------

-- MAGIC %r
-- MAGIC fit

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Conditional Counts of Outcomes
-- MAGIC Counts of outcomes are conditional on patients having tested positive or diagnosed for COVID. For *has_vent* or *is_dead* the condition is testing positive or being diagnosed for COVID coinciding with a hospitalization.

-- COMMAND ----------

-- DBTITLE 1,Patient Counts
-- MAGIC %r
-- MAGIC freq<-SparkR::sql("SELECT COUNT(DISTINCT(person_id)) AS COUNT,race_source_value,ethnicity_source_value,cov_tested,cov_positive,cov_positive_in_ip_any,cov_positive_in_ip_vent,cov_positive_dead,cov_positive_in_ip_dead
-- MAGIC FROM cov_patient 
-- MAGIC GROUP BY race_source_value,ethnicity_source_value,cov_tested,cov_positive,cov_positive_in_ip_any,cov_positive_in_ip_vent,cov_positive_dead,cov_positive_in_ip_dead
-- MAGIC ;")
-- MAGIC library(SparkR)
-- MAGIC freq<-as.data.frame(freq)
-- MAGIC freq$COUNT<-as.numeric(freq$COUNT)
-- MAGIC freq$race_source_value<-ifelse(freq$ethnicity_source_value=="HISPANIC","HISPANIC",
-- MAGIC                                ifelse(freq$race_source_value=="AMERICAN INDIAN OR ALASKAN NATIVE"|
-- MAGIC                                       freq$race_source_value=="OTHER"|
-- MAGIC                                       freq$race_source_value=="TWO OR MORE RACES"|
-- MAGIC                                       freq$race_source_value=="NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER"|
-- MAGIC                                       freq$race_source_value=="MISSING","OTHER_UNKNOWN",freq$race_source_value))
-- MAGIC freq<-aggregate(data=freq,COUNT~race_source_value+cov_tested+cov_positive+cov_positive_in_ip_any+cov_positive_in_ip_vent+cov_positive_dead+cov_positive_in_ip_dead,FUN="sum")
-- MAGIC freq

-- COMMAND ----------

SELECT COUNT(DISTINCT(person_id)) AS COUNT,
CASE WHEN ethnicity_source_value='HISPANIC' THEN 'HISPANIC' 
WHEN race_source_value='WHITE' THEN 'WHITE' 
WHEN race_source_value='BLACK OR AFRICAN AMERICAN' THEN 'AFRICAN_AMERICAN' 
WHEN race_source_value='ASIAN' THEN 'ASIAN' ELSE 'OTHER_UNKNOWN' END AS race,
cov_tested,cov_positive,cov_positive_in_ip_any,cov_positive_in_ip_vent,cov_positive_dead,cov_positive_in_ip_dead 
FROM cov_patient 
GROUP BY race,cov_tested,cov_positive,cov_positive_in_ip_any,cov_positive_in_ip_vent,cov_positive_dead,cov_positive_in_ip_dead 
HAVING COUNT>10 
ORDER BY COUNT DESC 
;

-- COMMAND ----------

-- DBTITLE 1,Euler Outcome Denominators (Conditional)
-- MAGIC %r
-- MAGIC library(stringr)
-- MAGIC library(eulerr)
-- MAGIC freq2<-aggregate(data=freq,COUNT~cov_tested+cov_positive+cov_positive_in_ip_any+cov_positive_dead+cov_positive_in_ip_vent,FUN="sum")
-- MAGIC freq2$cov_tested<-ifelse(freq2$cov_tested==1,"cov_tested","NA")
-- MAGIC freq2$cov_positive<-ifelse(freq2$cov_positive==1,"cov_positive","NA")
-- MAGIC freq2$cov_positive_in_ip_any<-ifelse(freq2$cov_positive_in_ip_any==1,"cov_positive_in_ip_any","NA")
-- MAGIC freq2$cov_hosp_has_vent<-ifelse(freq2$cov_positive_in_ip_vent==1,"cov_hosp_has_vent","NA")
-- MAGIC freq2$cov_positive_dead <-ifelse(freq2$cov_positive_dead ==1,"cov_positive_dead","NA")
-- MAGIC freq2$text<-paste0(freq2$cov_tested,"&",freq2$cov_positive,"&",freq2$cov_positive_in_ip_any,"&",freq2$cov_hosp_has_vent,"&",freq2$cov_positive_dead)
-- MAGIC freq2<-aggregate(data=freq2,COUNT~cov_tested+cov_positive+cov_positive_in_ip_any+cov_hosp_has_vent+text,FUN="sum")
-- MAGIC #freq2$text<-paste0(freq2$cov_tested,"&",freq2$cov_positive,"&",freq2$cov_positive_in_ip_any,"&",freq2$has_vent)
-- MAGIC freq2$text<-str_replace(freq2$text,"&NA&","&")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"NA&","")
-- MAGIC freq2$text<-str_replace_all(freq2$text,"&NA","")
-- MAGIC head(freq2,20)
-- MAGIC
-- MAGIC ex<-freq2$COUNT
-- MAGIC names(ex)<-freq2$text
-- MAGIC ex
-- MAGIC fit<-euler(ex[names(ex)!="NA"])
-- MAGIC set.seed(1234)
-- MAGIC plot(fit,legend=T,quantities=list(cex=.5))

-- COMMAND ----------

-- MAGIC %r
-- MAGIC fit

-- COMMAND ----------


