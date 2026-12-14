-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Analytical File Development
-- MAGIC
-- MAGIC This workbook documents the analytical file development for the COVID Health Outcomes project and includes several data elements that are detailed in Table 2. These include
-- MAGIC   1. All patients tested for active COVID infection 
-- MAGIC   2. Patients with COVID infection 
-- MAGIC   3. All patients with inpatient hospitalization 
-- MAGIC   4. Patients with inpatient hospitalization coinciding with COVID infection 
-- MAGIC   5. All deceased patients 
-- MAGIC   6. Patients whose deaths coincided with COVID infection 
-- MAGIC   7. Patients who were hospialized and whose deaths coincided with COVID infection 
-- MAGIC   8. Patients with inpatient hospitalization who had mechanical ventilation
-- MAGIC   9. Patients with inpatient hospitalization who had mechanical ventilation coinciding with COVID infection
-- MAGIC   10. Patients with inpatient hospitalization who had mechanical ventilation coinciding with COVID infection and death
-- MAGIC   
-- MAGIC There are two analytical files for this work: 
-- MAGIC   * Patient level: denominator equal to has_test=1, has_geo=1, has a valid MD tract and has_enc=1 between 3/1/2019 and 3/1/2021
-- MAGIC   * Encounter level: denominator equal to has_test=1, has_geo=1, has a valid MD tract and has_enc=1 between 3/1/2019 and 3/1/2021
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Creating Lookup Tables
-- MAGIC Look up tables for person_id and visi_occurrence_id (hereafter 'encounter_id') have been developed to assist with integrating information across OMOP tables and assembling the final patient or encounter level analytical tables. The process begins with cohort selection (patients) and ends with the integration of fields across various components. These include:
-- MAGIC   * Patient Demographics
-- MAGIC   * COVID Denominators (i.e. tested vs positive)
-- MAGIC   * Unconditional Outcome Markers (hospitalization, ventilation, death)
-- MAGIC   * Co-occuring COVID+ and Outcomes (hospitalization, death)
-- MAGIC   * Comorbidity Markers
-- MAGIC   * SIREN Social Needs
-- MAGIC   
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Cohort Selection and Patient Demographics
-- MAGIC **Inclusion Criteria**
-- MAGIC
-- MAGIC Patients were included if the following conditions were met:
-- MAGIC   1. No missing/invalid value for Age (DOB): >2022 or <1900
-- MAGIC   2. 1+ valid Census tract recorded in the State of Maryland
-- MAGIC   3. 1+ valid encounter between 3/1/2019 and 3/1/2021
-- MAGIC
-- MAGIC **Patient Demographics**
-- MAGIC
-- MAGIC Additionally, we defined mutually exclusive categories for patient gender and race:
-- MAGIC * Gender: 
-- MAGIC   * M: Male, male, m or M
-- MAGIC   * F: Female, female, f or F
-- MAGIC   * U: Unknown, unknown, u, U, o, O, undefined, null, or all other values
-- MAGIC * Race:
-- MAGIC   * IF ethnicity_source_value='HISPANIC' THEN race='HISPANIC'
-- MAGIC   * IF race_source_value='TWO OR MORE RACES' 
-- MAGIC     OR race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' 
-- MAGIC     OR race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' 
-- MAGIC     OR race_source_value='OTHER' 
-- MAGIC     OR race_source_value='MISSING' THEN race='OTHER_UNKNOWN' 
-- MAGIC     ELSE race=race_source_value (i.e. 'WHITE','BLACK OR AFRICAN AMERICAN', 'ASIAN')
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Consort Flow
select count(distinct(person_id)) as count,'starting denominator' as reason 
from crisp_jan2022_update.person
union all
select count(distinct(person_id)) as count,'excluded missing/invalid year of birth' as reason 
from crisp_jan2022_update.person where year_of_birth>2022 or year_of_birth<1900 or year_of_birth is null
union all
select count(distinct(t1.person_id)) as count,'excluded for missing/invalid geoid' as reason 
from crisp_jan2022_update.person t1 
left join crisp_jan2022_update.location t2 on t2.location_id=t1.location_id where left(t2.geoid,2)<>24 
union all
select 5493384-count(distinct(t1.person_id)) as count,'excluded no valid encounter between 3/2019 and 3/2021' as reason
from crisp_jan2022_update.person t1 
left join crisp_jan2022_update.visit_occurrence t3 on t3.person_id=t1.person_id 
where t3.visit_start_date<='2021-03-01' and t3.visit_start_date>='2019-03-01'
union all
select count(distinct(t1.person_id)) as count,'final denominator' as reason 
from crisp_jan2022_update.person t1 
left join crisp_jan2022_update.location t2 on t2.location_id=t1.location_id 
left join crisp_jan2022_update.visit_occurrence t3 on t3.person_id=t1.person_id
where t1.year_of_birth<=2022 and year_of_birth>=1900 and year_of_birth is not null 
and left(t2.geoid,2)=24
and t3.visit_start_date<='2021-03-01' and t3.visit_start_date>='2019-03-01'
;

-- COMMAND ----------

-- DBTITLE 1,Selection, Geography and Demographics
drop table temp0;
create table temp0(
person_id int,
gender varchar(50),
year_of_birth int,
race varchar(50),
geoid varchar(50)
);
insert into temp0
select t1.person_id,
case when t1.gender_source_value='F' or t1.gender_source_value='f' or t1.gender_source_value='female' or t1.gender_source_value='Female' or t1.gender_source_value='FEMALE' THEN 'F' 
when t1.gender_source_value='M' or t1.gender_source_value='m' or t1.gender_source_value='male' or t1.gender_source_value='Male' or t1.gender_source_value='MALE' THEN 'M' 
ELSE 'U' END AS gender,
t1.year_of_birth,
case when t1.ethnicity_source_value='HISPANIC' then 'HISPANIC' 
when t1.race_source_value='TWO OR MORE RACES' or t1.race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' or t1.race_source_value='OTHER' or t1.race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' or t1.race_source_value='MISSING' or t1.race_source_value is NULL then 'OTHER_UNKNOWN'
ELSE t1.race_source_value END AS race,
t3.geoid
from crisp_jan2022_update.person t1
inner join crisp_jan2022_update.visit_occurrence t2 on t2.person_id=t1.person_id 
left join crisp_jan2022_update.location t3 on t3.location_id=t1.location_id 
where t2.visit_start_date>='2019-03-01' AND t2.visit_start_date<='2021-03-01' 
and t1.year_of_birth<=2022 and t1.year_of_birth>=1900
and left(t3.geoid,2)=24
group by t1.person_id,gender,t1.year_of_birth,race,geoid
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## COVID Denominators
-- MAGIC We used the same operational definitions for Table 2 as in the analytical file development, only with the exclusion criteria applied from above.
-- MAGIC
-- MAGIC **Definitions**
-- MAGIC
-- MAGIC The components of the above definitions are operationalized as follows:
-- MAGIC
-- MAGIC   * Tested for COVID infection: 
-- MAGIC     * LOINC codes: ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') EXCLUDING ANTIBODY TESTS ('94507-1','94547-7','94562-6','94563-4','94761-4','94768-9','95125-1','95411-5','96603-6','99596-9','99597-7')
-- MAGIC     * ICD-10-CM codes: ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') EXCLUDING PERSONAL HISTORY ('Z86.16')
-- MAGIC   * Postive COVID infection: 
-- MAGIC     * LOINC: (above) where *value_source_value*='Positive' or *value_source_value*='Abnormal' or *value_source_value*='Detected' or *measurement_source_value* LIKE '%Positive' or *measurement_source_value* LIKE '%Abnormal' or *measurement_source_value* LIKE '%Detected'
-- MAGIC     * ICD-10-CM codes: (above) on either table: *crisp_sep2021.condition_occurrence* or *crisp_sep2021.observation*

-- COMMAND ----------

-- DBTITLE 1,cov_positive and cov_tested
drop table temp2;
create table temp2 
(
person_id int,
cov_positive int
);
INSERT INTO temp2 
SELECT t1.person_id, 
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
THEN 1 ELSE 0 END AS cov_positive 
FROM crisp_jan2022_update.condition_occurrence t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<='2021-03-01'
GROUP BY t1.person_id,t2.concept_code 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive
FROM crisp_jan2022_update.observation t3 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<='2021-03-01'
GROUP BY t3.person_id,t2.concept_code 
UNION ALL
SELECT t4.person_id,1 as cov_positive 
FROM crisp_jan2022_update.measurement t4 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<='2021-03-01'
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
SELECT person_id,max(cov_positive) AS cov_positive FROM temp2 WHERE cov_positive=1 GROUP BY person_id;
 
drop table temp3;
create table temp3 
(
person_id int,
LOINC string,
cov_tested int
);
INSERT INTO temp3 
SELECT t1.person_id,t2.concept_code AS LOINC,1 AS cov_tested 
FROM crisp_jan2022_update.measurement t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' and t1.measurement_date<='2021-03-01'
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
select person_id, max(cov_tested) as cov_tested from temp3 group by person_id 
union all 
select person_id,1 as cov_tested from cov_positive where cov_positive=1
;

-- COMMAND ----------

select count(distinct(person_id)),cov_positive from cov_positive group by cov_positive;

-- COMMAND ----------

select count(distinct(t1.person_id)),t1.cov_positive from cov_positive t1 
inner join temp0 t2 on t2.person_id=t1.person_id group by cov_positive;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Unconditional Outcomes
-- MAGIC The outcomes of interest (hospitalization, ventilation and death) were easy to define without respect to overlapping COVID infection. We have defined these independent of test positivity or diagnostic observation as follows:
-- MAGIC
-- MAGIC **Definitions**
-- MAGIC
-- MAGIC   * Hospitalization: any inpatient or inpatient with ED encounter from the visit_occurrence table, between 2020-03-01 and 2021-03-01
-- MAGIC   * Ventilation: any ICD-10-PCS observed event, for values '5A1935Z','5A1945Z','5A1955Z' in procedure_occurrence table, between 2020-03-01 and 2021-03-01
-- MAGIC   * ECMO: any ICD-10-PCS observed event, for values '5A15223','5A1522F','5A1522G','5A1522H'
-- MAGIC   * Death: any observed positive instance of death (non-null death date) in death table, between 2020-03-01 and 2021-03-01
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,hosp, vent, ecmo, dead
DROP TABLE hosp;
CREATE TABLE hosp
(
person_id int,
has_ip int
);
INSERT INTO hosp
SELECT DISTINCT(t1.person_id) AS person_id,1 AS has_ip 
FROM crisp_jan2022_update.visit_occurrence t1 
WHERE t1.visit_start_date>='2020-03-01' and t1.visit_start_date<='2021-03-01'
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
FROM crisp_jan2022_update.procedure_occurrence t1 
WHERE t1.procedure_date>='2020-03-01' and t1.procedure_date<='2021-03-01'
AND t1.procedure_source_value IN ('5A1935Z','5A1945Z','5A1955Z')
;

DROP TABLE ecmo;
CREATE TABLE ecmo 
(
person_id int,
has_ecmo int
);
INSERT INTO ecmo 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS has_ecmo 
FROM crisp_jan2022_update.procedure_occurrence t1 
WHERE t1.procedure_date>='2020-03-01' and t1.procedure_date<='2021-03-01'
AND t1.procedure_source_value IN ('5A15223','5A1522F','5A1522G','5A1522H')
;

DROP TABLE dead;
CREATE TABLE dead
(
person_id int,
is_dead int
);
INSERT INTO dead 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS is_dead 
FROM crisp_jan2022_update.death t1 
WHERE t1.death_date>='2020-03-01' and t1.death_date<='2021-03-01'
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Outcomes Coinciding with COVID Infection
-- MAGIC We further operationalized the definitions for hospitalization, ventilation and death as co-occurring with COVID infection according to some date parameter, indexed on the date of COVID detection. This parameter differed depending on whether the co-occurring marker was hospitalization, ventilation or death.
-- MAGIC
-- MAGIC **Definitions**
-- MAGIC
-- MAGIC The components of the above definitions are operationalized as follows:
-- MAGIC   * Inpatient hospitalization coinciding with COVID infection: 
-- MAGIC     * where *visit_source_value*='Inpatient' or *visit_source_value*='Inpatient with ED' in visit_occurrence table
-- MAGIC     * where ventilation is performed (defined below) in the absence of an inpatient marker (above)
-- MAGIC     * matching *encounter_id* with cov_positive test (by LOINC) or cov_positive dx (by ICD-10-CM)
-- MAGIC     * TBD: cov_positive by test or dx within some window of admission and/or discharge:
-- MAGIC       * prior to hosp: 14-days leading up to hospitalization --> hospitalized due to COVID
-- MAGIC       * after hosp: 7-days following discharge --> acquired COVID in hospital stay
-- MAGIC   * Ventilation coinciding with COVID infection: 
-- MAGIC     * ICD-10-PCS codes: ('5A1935Z','5A1945Z','5A1955Z') EXCLUDING CPAP,BIPAP AND NON-MECHANICAL VENTILATION ASSISTANCE ('5A19054','5A0955Z','5A0955A','5A09559','5A09558','5A09557','5A0945Z','5A0945B','5A0945A','5A09458','5A09457','5A0935Z','5A0935B','5A0935A','5A09359','5A09358','5A09357') 
-- MAGIC     * matching *encounter_id* with cov_positive test (by LOINC) or cov_positive dx (by ICD-10-CM)
-- MAGIC   * ECMO coinciding with COVID Infection:
-- MAGIC     * ICD-10-PCS codes: ('5A15223','5A1522F','5A1522G','5A1522H')
-- MAGIC     * matching *encounter_id* with cov_positive test (by LOINC) or cov_positive dx (by ICD-10-CM)
-- MAGIC   * Death coinciding with COVID Infection:
-- MAGIC     * TBD:
-- MAGIC       * prior to dx/lx: 30-days leading up to hospitalization --> dx/lx findings prior to and associated with death
-- MAGIC       * after dx/lx: 30-days following death --> post mortem findings

-- COMMAND ----------

-- DBTITLE 1,any_cov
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
FROM crisp_jan2022_update.condition_occurrence t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<='2021-03-01'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_jan2022_update.observation t3 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<='2021-03-01'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_jan2022_update.measurement t4 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<='2021-03-01'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;

drop table cov_date;
create table cov_date
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_date 
SELECT * from temp1 where cov_positive=1 group by encounter_id,person_id,start_date,cov_positive;

-- COMMAND ----------

-- DBTITLE 1,hosp_cov
--first identify positive individuals and any encounter where they met criteria
drop table temp2;
create table temp2 
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO temp2 
SELECT t1.person_id, 
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21')
THEN 1 ELSE 0 END AS cov_positive, 
t1.condition_start_date as start_date, t1.visit_occurrence_id as encounter_id 
FROM crisp_jan2022_update.condition_occurrence t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<='2021-03-01'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_jan2022_update.observation t3 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<='2021-03-01'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_jan2022_update.measurement t4 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<='2021-03-01'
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
SELECT person_id,max(cov_positive) AS cov_positive,start_date,encounter_id FROM temp2 WHERE cov_positive=1 GROUP BY person_id,encounter_id,start_date;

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
FROM crisp_jan2022_update.visit_occurrence t1 
LEFT JOIN cov_positive_date t2 ON t2.encounter_id=t1.visit_occurrence_id 
WHERE t1.visit_start_date>='2020-03-01' and t1.visit_start_date<='2021-03-01'
AND (t1.visit_source_value='Inpatient' OR t1.visit_source_value='Inpatient with ED') 
AND (t2.cov_positive=1)--this limits obs to just cov_positive encounter_ids, NOT by date
;
--select * from hosp_enc limit 10;
drop table temp3;--necessary because of testing that was done outside of hospitalization and had no linkage with encounter_id
create table temp3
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
INSERT INTO temp3
SELECT t1.person_id AS person_id,1 AS has_ip,
t1.visit_occurrence_id as encounter_id,t1.visit_start_date as ip_start_date,t1.visit_end_date as ip_end_date,t2.cov_positive as cov_positive,t2.start_date as cov_start_date,
case when t2.start_date is null then 0 
when t2.start_date>=date_sub(t1.visit_start_date, 14) AND t2.start_date<=date_add(t1.visit_end_date, 7) then 1 else 0 
end as cov_positive_in_ip_date 
FROM crisp_jan2022_update.visit_occurrence t1 
LEFT JOIN cov_positive_date t2 ON t2.person_id=t1.person_id --joins all positive test observations to date ranges for ip encounters
WHERE t1.visit_start_date>='2020-03-01' and t1.visit_start_date<='2021-03-01'
AND (t1.visit_source_value='Inpatient' OR t1.visit_source_value='Inpatient with ED') 
AND (t2.cov_positive=1)
;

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
cov_positive_in_ip_vent int,
cov_positive_in_ip_ecmo int
);
insert into hosp_date 
select t1.*,t2.death_date,
case when t2.death_date is null then 0 
when t2.death_date>=t1.ip_start_date and t2.death_date<=date_add(t1.ip_end_date,30) then 1 
else 0 end as cov_positive_in_ip_dead,
case when t3.procedure_source_value IN ('5A1935Z','5A1945Z','5A1955Z') and t1.cov_positive=1 then 1 else 0 end as cov_positive_in_ip_vent,
case when t3.procedure_source_value IN ('5A15223','5A1522F','5A1522G','5A1522H') and t1.cov_positive=1 then 1 else 0 end as cov_positive_in_ip_ecmo 
from temp3 t1
left join crisp_jan2022_update.death t2 on t2.person_id=t1.person_id 
left join crisp_jan2022_update.procedure_occurrence t3 on t3.visit_occurrence_id=t1.encounter_id
where cov_positive_in_ip_date=1;
;
--select * from hosp_date limit 100;

--union enc and date
drop table temp4;
create table temp4
(
person_id int,
cov_positive_in_ip_enc int,
cov_positive_in_ip_date int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int,
cov_positive_in_ip_ecmo int
);
insert into temp4
select person_id, max(cov_positive) as cov_positive_in_ip_enc,0 as cov_positive_in_ip_date,max(cov_positive) as cov_positive_in_ip_any,0 as cov_positive_in_ip_dead,0 as cov_positive_in_ip_vent, 0 as cov_positive_in_ip_ecmo 
from hosp_enc 
group by person_id 
union all
select person_id,0 as cov_positive_in_ip_enc,max(cov_positive_in_ip_date) as cov_positive_in_ip_date,max(cov_positive_in_ip_date) as cov_positive_in_ip_any,max(cov_positive_in_ip_dead) as cov_positive_in_ip_dead, max(cov_positive_in_ip_vent) as cov_positive_in_ip_vent, max(cov_positive_in_ip_ecmo) as cov_positive_in_ip_ecmo 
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
cov_positive_in_ip_vent int,
cov_positive_in_ip_ecmo int
);
insert into hosp_cov
select person_id,max(cov_positive_in_ip_enc) as cov_positive_in_ip_enc,max(cov_positive_in_ip_date) as cov_positive_in_ip_date,max(cov_positive_in_ip_date) as cov_positive_in_ip_any,max(cov_positive_in_ip_dead) as cov_positive_in_ip_dead,max(cov_positive_in_ip_vent) as cov_positive_in_ip_vent, max(cov_positive_in_ip_ecmo) as cov_positive_in_ip_ecmo 
from temp4 
group by person_id
;


select * from hosp_cov limit 100;

-- COMMAND ----------

-- DBTITLE 1,dead_cov
drop table temp2;
create table temp2
(
person_id int,
cov_start_date date,
death_date date,
cov_positive_dead int
);
insert into temp2 
select t1.person_id as person_id,t1.start_date as cov_start_date,t2.death_date as death_date,
case when t2.death_date is null then 0 
when t2.death_date>=date_sub(t1.start_date,30) and t2.death_date<=date_add(t1.start_date,30) then 1 --patient dies w/in 30days of cov_positive
else 0 end as cov_positive_dead 
from cov_positive_date t1 
left join crisp_jan2022_update.death t2 on t1.person_id=t2.person_id
;

drop table dead_cov;
create table dead_cov
(
person_id int,
cov_positive_dead int 
);
insert into dead_cov 
select person_id,cov_positive_dead 
from temp2 
where cov_positive_dead=1
;

select count(distinct(person_id)),cov_positive_dead from dead_cov group by cov_positive_dead;
select * from dead_cov limit 100;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Comorbid Conditions between March 2019 and March 2021
-- MAGIC The 3/2019-3/2021 period was selected for an extended period of observable events to assist with the detection of clinically relevant diseases and conditions that predispose our cohort to more severe outcomes. These are known to include diabetes, obesity, COPD and various cancers.
-- MAGIC
-- MAGIC Because the observation period is limited to March 2020 to March 2021 for clinical data, overlapping with large scale COVID testing, we decided to include comorbidity markers aggregated from this period plus a 12mos lead in period from March 2019. This equates to an aggregation of clinical records over two years to flag instances of known comorbidities, at the patient level. Similarly, we use the selected SIREN social needs markers to indicate whether a patient had one of four social needs that have been used in our prior population health research in social determinants.

-- COMMAND ----------

-- DBTITLE 1,Charlson and Elixhauser
drop table temp1;
create table temp1
(
person_id int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,

ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int
);
insert into temp1
SELECT t1.person_id,

--charlson
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I21','I22') OR SUBSTRING(t2.concept_code,1,5) IN ('I25.2'))) THEN 1 ELSE 0 END) AS MI_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I09.9','I11.0','I13.0','I13.2','I25.5','I42.0','I42.5','I42.6','I42.7','I42.8','I42.9','P29.0') OR SUBSTRING(t2.concept_code,1,3) IN ('I43','I50'))) THEN 1 ELSE 0 END) AS CHF_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I70','I71') OR SUBSTRING(t2.concept_code,1,5) IN ('I73.1','I73.8','I73.9','I77.1','I79.0','I79.2','K55.1','K55.8','K55.9','Z95.8','Z95.9'))) THEN 1 ELSE 0 END) AS PVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G45','G46') OR t2.concept_code BETWEEN 'I60.' AND 'I69.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('H34.0'))) THEN 1 ELSE 0 END) AS CVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G30') OR t2.concept_code BETWEEN 'F00.' AND 'F03.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('F05.1','G31.1'))) THEN 1 ELSE 0 END) AS DEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I27.8','I27.9','J68.4','J70.1','J70.3') OR t2.concept_code BETWEEN 'J40.' AND 'J47.ZZZZ' OR t2.concept_code BETWEEN 'J60.' AND 'J67.ZZZZ')) THEN 1 ELSE 0 END) AS CPD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06') OR t2.concept_code BETWEEN 'M32.' AND 'M34.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('M31.5','M35.1','M35.3','M36.0'))) THEN 1 ELSE 0 END) AS RHD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'K25.' AND 'K28.ZZZZ')) THEN 1 ELSE 0 END) AS PUD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B18','K73','K74') OR SUBSTRING(t2.concept_code,1,5) IN ('K70.0','K70.1','K70.2','K70.3','K70.9','K71.3','K71.4','K71.5','K71.7','K76.0','K76.2','K76.3','K76.4','K76.8','K76.9','Z94.4'))) THEN 1 ELSE 0 END) AS MLD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.0','E10.1','E10.6','E10.8','E10.9','E11.0','E11.1','E11.6','E11.8','E11.9','E12.0','E12.1','E12.6','E12.8','E12.9','E13.0','E13.1','E13.6','E13.8','E13.9','E14.0','E14.1','E14.6','E14.8','E14.9'))) THEN 1 ELSE 0 END) AS DWO_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.2','E10.3','E10.4','E10.5','E10.7','E11.2','E11.3','E11.4','E11.5','E11.7','E12.2','E12.3','E12.4','E12.5','E12.7','E13.2','E13.3','E13.4','E13.5','E13.7','E14.2','E14.3','E14.4','E14.5','E14.7'))) THEN 1 ELSE 0 END) AS DCC_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('G04.1','G11.4','G80.1','G80.2','G83.0','G83.1','G83.2','G83.3','G83.4','G83.9') OR SUBSTRING(t2.concept_code,1,3) IN ('G81','G82'))) 
THEN 1 ELSE 0 END) AS HEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('N18','N19') OR SUBSTRING(t2.concept_code,1,5) IN ('I12.0','I13.1','N03.2','N03.3','N03.4','N03.5','N03.6','N03.7','N05.2','N05.3','N05.4','N05.5','N05.6','N05.7','N25.0','Z49.0','Z49.1','Z49.2','Z94.0','Z99.2'))) THEN 1 ELSE 0 END) AS RED_QUAN_FLG, 
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I85.0','I85.9','I86.4','I98.2','K70.4','K71.1','K72.1','K72.9','K76.5','K76.6','K76.7'))) THEN 1 ELSE 0 END) AS SLD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'C77.' AND 'C80.ZZZZ')) THEN 1 ELSE 0 END) AS MET_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B24') OR t2.concept_code BETWEEN 'B20.' AND 'B22.ZZZZ')) THEN 1 ELSE 0 END) AS HIV_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C88') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ' OR t2.concept_code BETWEEN 'C81.' AND 'C85.ZZZZ' OR t2.concept_code BETWEEN 'C90.' AND 'C97.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_QUAN_FLG,

--elixhauser additions
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I47','I48','I49') OR SUBSTRING(t2.concept_code,1,5) IN ('I44.1','I44.2','I44.3','I45.6','I45.9','R00.0','R00.1','R00.8','T82.1','Z45.0','Z95.0'))) THEN 1 ELSE 0 END) AS ART_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('A52.0','I09.1','I09.8','Z95.2','Z95.3','Z95.4') OR t2.concept_code BETWEEN 'I05.' AND 'I08.99' OR t2.concept_code BETWEEN 'I34.' AND 'I39.99' OR t2.concept_code BETWEEN 'Q23.0' AND 'Q23.39')) THEN 1 ELSE 0 END) AS VAL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I28.0','I28.8','I28.9') OR t2.concept_code BETWEEN 'I26.' AND 'I27.9')) THEN 1 ELSE 0 END) AS PCD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,4) IN ('I10.')) or substring(t2.concept_code,1,5) in ('R03.0')) THEN 1 ELSE 0 END) AS HNU_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I11','I12','I13','I15'))) THEN 1 ELSE 0 END) AS HNC_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G10','G11','G12','G13','G20','G21','G22','G32','G35','G36','G37','G40','G41','R56') OR SUBSTRING(t2.concept_code,1,5) IN ('G25.4','G25.5','G31.2','G31.8','G31.9','G93.1','G93.4','R47.0'))) THEN 1 ELSE 0 END) AS OND_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E89.0') OR t2.concept_code BETWEEN 'E00.' AND 'E03.99')) THEN 1 ELSE 0 END) AS HTY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C96') OR t2.concept_code BETWEEN 'C81.' AND 'C85.99' OR t2.concept_code BETWEEN 'C88.' AND 'C88.99' OR SUBSTRING(t2.concept_code,1,5) IN ('C90.0','C90.2'))) THEN 1 ELSE 0 END) AS LYM_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C97') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06','M08','M32','M33','M34','M35','M45') OR SUBSTRING(t2.concept_code,1,5) IN ('L94.0','L94.1','L94.3','M12.0','M12.3','M31.0','M31.1','M31.2','M31.3','M46.1','M46.8','M46.9'))) THEN 1 ELSE 0 END) AS RCV_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D69.1','D69.3','D69.4','D69.5','D69.6') OR t2.concept_code BETWEEN 'D65.' AND 'D68.99')) THEN 1 ELSE 0 END) AS COA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E66'))) THEN 1 ELSE 0 END) AS OBE_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('R63.4') OR SUBSTRING(t2.concept_code,1,3) IN ('R64') OR t2.concept_code BETWEEN 'E40.' AND 'E46.99')) THEN 1 ELSE 0 END) AS WEL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E86','E87') OR SUBSTRING(t2.concept_code,1,5) IN ('E22.2'))) THEN 1 ELSE 0 END) AS FED_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('D51','D52','D53') OR SUBSTRING(t2.concept_code,1,5) IN ('D50.8','D50.9'))) THEN 1 ELSE 0 END) AS DEA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D50.0'))) THEN 1 ELSE 0 END) AS BLA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F10','E52','T51') OR SUBSTRING(t2.concept_code,1,5) IN ('G62.1','I42.6','K29.2','K70.0','K70.3','K70.9','Z50.2','Z71.4','Z72.1'))) THEN 1 ELSE 0 END) AS AAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F11','F12','F13','F14','F15','F16','F18','F19') OR SUBSTRING(t2.concept_code,1,5) IN ('Z71.5','Z72.2'))) THEN 1 ELSE 0 END) AS DAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F20','F22','F23','F24','F25','F28','F29') OR SUBSTRING(t2.concept_code,1,5) IN ('F30.2','F31.2','F31.5'))) THEN 1 ELSE 0 END) AS PSY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F32','F33') OR SUBSTRING(t2.concept_code,1,5) IN ('F20.4','F31.3','F31.4','F31.5','F34.1','F41.2','F43.2'))) THEN 1 ELSE 0 END) AS DEP_AHRQ_FLG 
FROM crisp_jan2022_update.condition_occurrence t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2019-03-01' 
GROUP BY t1.person_id

UNION ALL

SELECT t3.person_id,

--charlson
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I21','I22') OR SUBSTRING(t2.concept_code,1,5) IN ('I25.2'))) THEN 1 ELSE 0 END) AS MI_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I09.9','I11.0','I13.0','I13.2','I25.5','I42.0','I42.5','I42.6','I42.7','I42.8','I42.9','P29.0') OR SUBSTRING(t2.concept_code,1,3) IN ('I43','I50'))) THEN 1 ELSE 0 END) AS CHF_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I70','I71') OR SUBSTRING(t2.concept_code,1,5) IN ('I73.1','I73.8','I73.9','I77.1','I79.0','I79.2','K55.1','K55.8','K55.9','Z95.8','Z95.9'))) THEN 1 ELSE 0 END) AS PVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G45','G46') OR t2.concept_code BETWEEN 'I60.' AND 'I69.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('H34.0'))) THEN 1 ELSE 0 END) AS CVD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G30') OR t2.concept_code BETWEEN 'F00.' AND 'F03.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('F05.1','G31.1'))) THEN 1 ELSE 0 END) AS DEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I27.8','I27.9','J68.4','J70.1','J70.3') OR t2.concept_code BETWEEN 'J40.' AND 'J47.ZZZZ' OR t2.concept_code BETWEEN 'J60.' AND 'J67.ZZZZ')) THEN 1 ELSE 0 END) AS CPD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06') OR t2.concept_code BETWEEN 'M32.' AND 'M34.ZZZZ' OR SUBSTRING(t2.concept_code,1,5) IN ('M31.5','M35.1','M35.3','M36.0'))) THEN 1 ELSE 0 END) AS RHD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'K25.' AND 'K28.ZZZZ')) THEN 1 ELSE 0 END) AS PUD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B18','K73','K74') OR SUBSTRING(t2.concept_code,1,5) IN ('K70.0','K70.1','K70.2','K70.3','K70.9','K71.3','K71.4','K71.5','K71.7','K76.0','K76.2','K76.3','K76.4','K76.8','K76.9','Z94.4'))) THEN 1 ELSE 0 END) AS MLD_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.0','E10.1','E10.6','E10.8','E10.9','E11.0','E11.1','E11.6','E11.8','E11.9','E12.0','E12.1','E12.6','E12.8','E12.9','E13.0','E13.1','E13.6','E13.8','E13.9','E14.0','E14.1','E14.6','E14.8','E14.9'))) THEN 1 ELSE 0 END) AS DWO_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E10.2','E10.3','E10.4','E10.5','E10.7','E11.2','E11.3','E11.4','E11.5','E11.7','E12.2','E12.3','E12.4','E12.5','E12.7','E13.2','E13.3','E13.4','E13.5','E13.7','E14.2','E14.3','E14.4','E14.5','E14.7'))) THEN 1 ELSE 0 END) AS DCC_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('G04.1','G11.4','G80.1','G80.2','G83.0','G83.1','G83.2','G83.3','G83.4','G83.9') OR SUBSTRING(t2.concept_code,1,3) IN ('G81','G82'))) 
THEN 1 ELSE 0 END) AS HEM_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('N18','N19') OR SUBSTRING(t2.concept_code,1,5) IN ('I12.0','I13.1','N03.2','N03.3','N03.4','N03.5','N03.6','N03.7','N05.2','N05.3','N05.4','N05.5','N05.6','N05.7','N25.0','Z49.0','Z49.1','Z49.2','Z94.0','Z99.2'))) THEN 1 ELSE 0 END) AS RED_QUAN_FLG, 
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I85.0','I85.9','I86.4','I98.2','K70.4','K71.1','K72.1','K72.9','K76.5','K76.6','K76.7'))) THEN 1 ELSE 0 END) AS SLD_QUAN_FLG,
MAX(CASE WHEN ((t2.concept_code BETWEEN 'C77.' AND 'C80.ZZZZ')) THEN 1 ELSE 0 END) AS MET_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('B24') OR t2.concept_code BETWEEN 'B20.' AND 'B22.ZZZZ')) THEN 1 ELSE 0 END) AS HIV_QUAN_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C88') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ' OR t2.concept_code BETWEEN 'C81.' AND 'C85.ZZZZ' OR t2.concept_code BETWEEN 'C90.' AND 'C97.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_QUAN_FLG,

--elixhauser additions
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I47','I48','I49') OR SUBSTRING(t2.concept_code,1,5) IN ('I44.1','I44.2','I44.3','I45.6','I45.9','R00.0','R00.1','R00.8','T82.1','Z45.0','Z95.0'))) THEN 1 ELSE 0 END) AS ART_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('A52.0','I09.1','I09.8','Z95.2','Z95.3','Z95.4') OR t2.concept_code BETWEEN 'I05.' AND 'I08.99' OR t2.concept_code BETWEEN 'I34.' AND 'I39.99' OR t2.concept_code BETWEEN 'Q23.0' AND 'Q23.39')) THEN 1 ELSE 0 END) AS VAL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('I28.0','I28.8','I28.9') OR t2.concept_code BETWEEN 'I26.' AND 'I27.9')) THEN 1 ELSE 0 END) AS PCD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,4) IN ('I10.')) or substring(t2.concept_code,1,5) in ('R03.0')) THEN 1 ELSE 0 END) AS HNU_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('I11','I12','I13','I15'))) THEN 1 ELSE 0 END) AS HNC_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('G10','G11','G12','G13','G20','G21','G22','G32','G35','G36','G37','G40','G41','R56') OR SUBSTRING(t2.concept_code,1,5) IN ('G25.4','G25.5','G31.2','G31.8','G31.9','G93.1','G93.4','R47.0'))) THEN 1 ELSE 0 END) AS OND_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E89.0') OR t2.concept_code BETWEEN 'E00.' AND 'E03.99')) THEN 1 ELSE 0 END) AS HTY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C96') OR t2.concept_code BETWEEN 'C81.' AND 'C85.99' OR t2.concept_code BETWEEN 'C88.' AND 'C88.99' OR SUBSTRING(t2.concept_code,1,5) IN ('C90.0','C90.2'))) THEN 1 ELSE 0 END) AS LYM_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('C43','C97') OR t2.concept_code BETWEEN 'C00.' AND 'C26.ZZZZ' OR t2.concept_code BETWEEN 'C30.' AND 'C34.ZZZZ' OR t2.concept_code BETWEEN 'C37.' AND 'C41.ZZZZ' OR t2.concept_code BETWEEN 'C45.' AND 'C58.ZZZZ' OR t2.concept_code BETWEEN 'C60.' AND 'C76.ZZZZ')) THEN 1 ELSE 0 END) AS CAN_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('M05','M06','M08','M32','M33','M34','M35','M45') OR SUBSTRING(t2.concept_code,1,5) IN ('L94.0','L94.1','L94.3','M12.0','M12.3','M31.0','M31.1','M31.2','M31.3','M46.1','M46.8','M46.9'))) THEN 1 ELSE 0 END) AS RCV_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D69.1','D69.3','D69.4','D69.5','D69.6') OR t2.concept_code BETWEEN 'D65.' AND 'D68.99')) THEN 1 ELSE 0 END) AS COA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E66'))) THEN 1 ELSE 0 END) AS OBE_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('R63.4') OR SUBSTRING(t2.concept_code,1,3) IN ('R64') OR t2.concept_code BETWEEN 'E40.' AND 'E46.99')) THEN 1 ELSE 0 END) AS WEL_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('E86','E87') OR SUBSTRING(t2.concept_code,1,5) IN ('E22.2'))) THEN 1 ELSE 0 END) AS FED_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('D51','D52','D53') OR SUBSTRING(t2.concept_code,1,5) IN ('D50.8','D50.9'))) THEN 1 ELSE 0 END) AS DEA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('D50.0'))) THEN 1 ELSE 0 END) AS BLA_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F10','E52','T51') OR SUBSTRING(t2.concept_code,1,5) IN ('G62.1','I42.6','K29.2','K70.0','K70.3','K70.9','Z50.2','Z71.4','Z72.1'))) THEN 1 ELSE 0 END) AS AAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F11','F12','F13','F14','F15','F16','F18','F19') OR SUBSTRING(t2.concept_code,1,5) IN ('Z71.5','Z72.2'))) THEN 1 ELSE 0 END) AS DAD_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F20','F22','F23','F24','F25','F28','F29') OR SUBSTRING(t2.concept_code,1,5) IN ('F30.2','F31.2','F31.5'))) THEN 1 ELSE 0 END) AS PSY_AHRQ_FLG,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,3) IN ('F32','F33') OR SUBSTRING(t2.concept_code,1,5) IN ('F20.4','F31.3','F31.4','F31.5','F34.1','F41.2','F43.2'))) THEN 1 ELSE 0 END) AS DEP_AHRQ_FLG 
FROM crisp_jan2022_update.observation t3
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2019-03-01' 
GROUP BY t3.person_id
;

drop table temp2;
create table temp2
(
person_id int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,

ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int
);
insert into temp2
select person_id,
max(MI_QUAN_FLG) as MI_QUAN_FLG,
max(CHF_QUAN_FLG) as CHF_QUAN_FLG,
max(PVD_QUAN_FLG) as PVD_QUAN_FLG,
max(CVD_QUAN_FLG) as CVD_QUAN_FLG,
max(DEM_QUAN_FLG) as DEM_QUAN_FLG,
max(CPD_QUAN_FLG) as CPD_QUAN_FLG,
max(RHD_QUAN_FLG) as RHD_QUAN_FLG,
max(PUD_QUAN_FLG) as PUD_QUAN_FLG,
max(MLD_QUAN_FLG) as MLD_QUAN_FLG,
max(DWO_QUAN_FLG) as DWO_QUAN_FLG,
max(DCC_QUAN_FLG) as DCC_QUAN_FLG,
max(HEM_QUAN_FLG) as HEM_QUAN_FLG,
max(RED_QUAN_FLG) as RED_QUAN_FLG,
max(SLD_QUAN_FLG) as SLD_QUAN_FLG,
max(MET_QUAN_FLG) as MET_QUAN_FLG,
max(HIV_QUAN_FLG) as HIV_QUAN_FLG,
max(CAN_QUAN_FLG) as CAN_QUAN_FLG,

max(ART_AHRQ_FLG) as ART_AHRQ_FLG,
max(VAL_AHRQ_FLG) as VAL_AHRQ_FLG,
max(PCD_AHRQ_FLG) as PCD_AHRQ_FLG,
max(HNU_AHRQ_FLG) as HNU_AHRQ_FLG,
max(HNC_AHRQ_FLG) as HNC_AHRQ_FLG,
max(OND_AHRQ_FLG) as OND_AHRQ_FLG,
max(HTY_AHRQ_FLG) as HTY_AHRQ_FLG,
max(LYM_AHRQ_FLG) as LYM_AHRQ_FLG,
max(CAN_AHRQ_FLG) as CAN_AHRQ_FLG,
max(RCV_AHRQ_FLG) as RCV_AHRQ_FLG,
max(COA_AHRQ_FLG) as COA_AHRQ_FLG,
max(OBE_AHRQ_FLG) as OBE_AHRQ_FLG,
max(WEL_AHRQ_FLG) as WEL_AHRQ_FLG,
max(FED_AHRQ_FLG) as FED_AHRQ_FLG,
max(DEA_AHRQ_FLG) as DEA_AHRQ_FLG,
max(BLA_AHRQ_FLG) as BLA_AHRQ_FLG,
max(AAD_AHRQ_FLG) as AAD_AHRQ_FLG,
max(DAD_AHRQ_FLG) as DAD_AHRQ_FLG,
max(PSY_AHRQ_FLG) as PSY_AHRQ_FLG,
max(DEP_AHRQ_FLG) as DEP_AHRQ_FLG 
from temp1 
group by person_id
;

drop table comorb_charl_elix;
create table comorb_charl_elix
(
person_id int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,

ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int,

CHARLSON_SCORE int,
CHARLSON_WEIGHTED_SCORE int,
ELIXHAUSER_SCORE int,
ELIXHAUSER_AHRQ_WEIGHTED int
);
insert into comorb_charl_elix
SELECT person_id,MI_QUAN_FLG,CHF_QUAN_FLG,PVD_QUAN_FLG,CVD_QUAN_FLG,DEM_QUAN_FLG,CPD_QUAN_FLG,RHD_QUAN_FLG,PUD_QUAN_FLG,MLD_QUAN_FLG,DWO_QUAN_FLG,DCC_QUAN_FLG,HEM_QUAN_FLG,RED_QUAN_FLG,SLD_QUAN_FLG,MET_QUAN_FLG,HIV_QUAN_FLG,CAN_QUAN_FLG,ART_AHRQ_FLG,VAL_AHRQ_FLG,PCD_AHRQ_FLG,HNU_AHRQ_FLG,HNC_AHRQ_FLG,OND_AHRQ_FLG,HTY_AHRQ_FLG,LYM_AHRQ_FLG,CAN_AHRQ_FLG,RCV_AHRQ_FLG,COA_AHRQ_FLG,OBE_AHRQ_FLG,WEL_AHRQ_FLG,FED_AHRQ_FLG,DEA_AHRQ_FLG,BLA_AHRQ_FLG,AAD_AHRQ_FLG,DAD_AHRQ_FLG,PSY_AHRQ_FLG,DEP_AHRQ_FLG,
MI_QUAN_FLG+CHF_QUAN_FLG+PVD_QUAN_FLG+CVD_QUAN_FLG+DEM_QUAN_FLG+CPD_QUAN_FLG+RHD_QUAN_FLG+PUD_QUAN_FLG+MLD_QUAN_FLG+DWO_QUAN_FLG+DCC_QUAN_FLG+HEM_QUAN_FLG+RED_QUAN_FLG+CAN_QUAN_FLG+SLD_QUAN_FLG+MET_QUAN_FLG+HIV_QUAN_FLG AS CHARLSON_SCORE,
MI_QUAN_FLG+CHF_QUAN_FLG+PVD_QUAN_FLG+CVD_QUAN_FLG+DEM_QUAN_FLG+CPD_QUAN_FLG+RHD_QUAN_FLG+PUD_QUAN_FLG+MLD_QUAN_FLG+DWO_QUAN_FLG+(2*DCC_QUAN_FLG)+(2*HEM_QUAN_FLG)+(2*RED_QUAN_FLG)+(2*CAN_QUAN_FLG)+(3*SLD_QUAN_FLG)+(6*MET_QUAN_FLG)+(6*HIV_QUAN_FLG) AS CHARLSON_WEIGHTED_SCORE,
CHF_QUAN_FLG+ART_AHRQ_FLG+VAL_AHRQ_FLG+PCD_AHRQ_FLG+PVD_QUAN_FLG+(CASE WHEN HNU_AHRQ_FLG=1 OR HNC_AHRQ_FLG=1 THEN 1 ELSE 0 END)+HEM_QUAN_FLG+OND_AHRQ_FLG+CPD_QUAN_FLG+DWO_QUAN_FLG+DCC_QUAN_FLG+HTY_AHRQ_FLG+RED_QUAN_FLG+(CASE WHEN MLD_QUAN_FLG=1 OR SLD_QUAN_FLG=1 THEN 1 ELSE 0 END)+PUD_QUAN_FLG+HIV_QUAN_FLG+LYM_AHRQ_FLG+MET_QUAN_FLG+CAN_AHRQ_FLG+RCV_AHRQ_FLG+COA_AHRQ_FLG+OBE_AHRQ_FLG+WEL_AHRQ_FLG+FED_AHRQ_FLG+DEA_AHRQ_FLG+BLA_AHRQ_FLG+AAD_AHRQ_FLG+DAD_AHRQ_FLG+PSY_AHRQ_FLG+DEP_AHRQ_FLG AS ELIXHAUSER_SCORE,
(9*CHF_QUAN_FLG)+(0*ART_AHRQ_FLG)+(0*VAL_AHRQ_FLG)+(6*PCD_AHRQ_FLG)+(3*PVD_QUAN_FLG)+(-1*(CASE WHEN HNU_AHRQ_FLG=1 OR HNC_AHRQ_FLG=1 THEN 1 ELSE 0 END))+(5*HEM_QUAN_FLG)+(5*OND_AHRQ_FLG)+(3*CPD_QUAN_FLG)+(0*DWO_QUAN_FLG)+(-3*DCC_QUAN_FLG)+(0*HTY_AHRQ_FLG)+(6*RED_QUAN_FLG)+(4*(CASE WHEN MLD_QUAN_FLG=1 OR SLD_QUAN_FLG=1 THEN 1 ELSE 0 END))+(0*PUD_QUAN_FLG)+(0*HIV_QUAN_FLG)+(6*LYM_AHRQ_FLG)+(14*MET_QUAN_FLG)+(7*CAN_AHRQ_FLG)+(0*RCV_AHRQ_FLG)+(11*COA_AHRQ_FLG)+(-5*OBE_AHRQ_FLG)+(9*WEL_AHRQ_FLG)+(11*FED_AHRQ_FLG)+(-2*DEA_AHRQ_FLG)+(-3*BLA_AHRQ_FLG)+(-1*AAD_AHRQ_FLG)+(-7*DAD_AHRQ_FLG)+(-5*PSY_AHRQ_FLG)+(-5*DEP_AHRQ_FLG) AS ELIXHAUSER_AHRQ_WEIGHTED
from temp2 
;



-- COMMAND ----------

-- DBTITLE 1,SIREN Social Needs
drop table temp1;
create table temp1
(
person_id int,
SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int
);
insert into temp1
SELECT t1.person_id as person_id,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.5','Z59.6','Z59.7','Z59.8'))) THEN 1 ELSE 0 END) AS SIREN_FINANCES,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E63.9','Z59.4','Z73.8'))) THEN 1 ELSE 0 END) AS SIREN_FOOD,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.0','Z59.1','Z77.0','Z77.1'))) THEN 1 ELSE 0 END) AS SIREN_HOUSING,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.8','Z76.8'))) THEN 1 ELSE 0 END) AS SIREN_TRANSPORTATION
FROM crisp_jan2022_update.condition_occurrence t1
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
where t1.condition_start_date>='2019-03-01'
GROUP BY t1.person_id
union all
SELECT t3.person_id as person_id,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.5','Z59.6','Z59.7','Z59.8'))) THEN 1 ELSE 0 END) AS SIREN_FINANCES,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('E63.9','Z59.4','Z73.8'))) THEN 1 ELSE 0 END) AS SIREN_FOOD,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.0','Z59.1','Z77.0','Z77.1'))) THEN 1 ELSE 0 END) AS SIREN_HOUSING,
MAX(CASE WHEN ((SUBSTRING(t2.concept_code,1,5) IN ('Z59.8','Z76.8'))) THEN 1 ELSE 0 END) AS SIREN_TRANSPORTATION
FROM crisp_jan2022_update.observation t3
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2019-03-01' 
GROUP BY t3.person_id
;

drop table temp2;
create table temp2 
(
person_id int,
SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int
);
insert into temp2
select person_id,
MAX(SIREN_FINANCES) AS SIREN_FINANCES,MAX(SIREN_FOOD) AS SIREN_FOOD,MAX(SIREN_HOUSING) AS SIREN_HOUSING,MAX(SIREN_TRANSPORTATION) as SIREN_TRANSPORTATION
from temp1
group by person_id
;

drop table siren_sn;
create table siren_sn 
(
person_id int,
SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int,
SIREN_ANY_SN int,
COUNT_SIREN_SN int
);
insert into siren_sn
select person_id,siren_finances,siren_food,siren_housing,siren_transportation,
CASE WHEN SIREN_FINANCES+SIREN_FOOD+SIREN_HOUSING+SIREN_TRANSPORTATION>0 THEN 1 ELSE 0 END AS SIREN_ANY_SN,
SIREN_FINANCES+SIREN_FOOD+SIREN_HOUSING+SIREN_TRANSPORTATION AS COUNT_SIREN_SN 
from temp2 
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Patient Level File

-- COMMAND ----------

-- DBTITLE 1,Patient File
DROP TABLE cov_patient;
CREATE TABLE cov_patient
(
person_id int,
gender varchar(50),
year_of_birth int,
race varchar(50),
geoid varchar(50),
cov_tested int,
cov_positive int,
has_ip int,
has_vent int,
is_dead int,
cov_positive_dead int,
cov_positive_in_ip_any int,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int,
cov_positive_in_ip_ecmo int,
MI_QUAN_FLG int,
CHF_QUAN_FLG int,
PVD_QUAN_FLG int,
CVD_QUAN_FLG int,
DEM_QUAN_FLG int,
CPD_QUAN_FLG int,
RHD_QUAN_FLG int,
PUD_QUAN_FLG int,
MLD_QUAN_FLG int,
DWO_QUAN_FLG int,
DCC_QUAN_FLG int,
HEM_QUAN_FLG int,
RED_QUAN_FLG int,
SLD_QUAN_FLG int,
MET_QUAN_FLG int,
HIV_QUAN_FLG int,
CAN_QUAN_FLG int,

ART_AHRQ_FLG int,
VAL_AHRQ_FLG int,
PCD_AHRQ_FLG int,
HNU_AHRQ_FLG int,
HNC_AHRQ_FLG int,
OND_AHRQ_FLG int,
HTY_AHRQ_FLG int,
LYM_AHRQ_FLG int,
CAN_AHRQ_FLG int,
RCV_AHRQ_FLG int,
COA_AHRQ_FLG int,
OBE_AHRQ_FLG int,
WEL_AHRQ_FLG int,
FED_AHRQ_FLG int,
DEA_AHRQ_FLG int,
BLA_AHRQ_FLG int,
AAD_AHRQ_FLG int,
DAD_AHRQ_FLG int,
PSY_AHRQ_FLG int,
DEP_AHRQ_FLG int,

CHARLSON_SCORE int,
CHARLSON_WEIGHTED_SCORE int,
ELIXHAUSER_SCORE int,
ELIXHAUSER_AHRQ_WEIGHTED int,

SIREN_FINANCES int,
SIREN_FOOD int,
SIREN_HOUSING int,
SIREN_TRANSPORTATION int,
SIREN_ANY_SN int,
COUNT_SIREN_SN int
);
INSERT INTO cov_patient 
SELECT distinct(t1.person_id),t1.gender,t1.year_of_birth,t1.race,t1.geoid,
t2.cov_tested,t3.cov_positive,t4.has_ip,t5.has_vent,t6.is_dead,t8.cov_positive_dead,t7.cov_positive_in_ip_any,t7.cov_positive_in_ip_dead,t7.cov_positive_in_ip_vent,t7.cov_positive_in_ip_ecmo,
MI_QUAN_FLG,CHF_QUAN_FLG,PVD_QUAN_FLG,CVD_QUAN_FLG,DEM_QUAN_FLG,CPD_QUAN_FLG,RHD_QUAN_FLG,PUD_QUAN_FLG,MLD_QUAN_FLG,DWO_QUAN_FLG,DCC_QUAN_FLG,HEM_QUAN_FLG,RED_QUAN_FLG,SLD_QUAN_FLG,MET_QUAN_FLG,HIV_QUAN_FLG,CAN_QUAN_FLG,ART_AHRQ_FLG,VAL_AHRQ_FLG,PCD_AHRQ_FLG,HNU_AHRQ_FLG,HNC_AHRQ_FLG,OND_AHRQ_FLG,HTY_AHRQ_FLG,LYM_AHRQ_FLG,CAN_AHRQ_FLG,RCV_AHRQ_FLG,COA_AHRQ_FLG,OBE_AHRQ_FLG,WEL_AHRQ_FLG,FED_AHRQ_FLG,DEA_AHRQ_FLG,BLA_AHRQ_FLG,AAD_AHRQ_FLG,DAD_AHRQ_FLG,PSY_AHRQ_FLG,DEP_AHRQ_FLG,
t9.CHARLSON_SCORE,t9.CHARLSON_WEIGHTED_SCORE,t9.ELIXHAUSER_SCORE,t9.ELIXHAUSER_AHRQ_WEIGHTED,
t10.SIREN_FINANCES,t10.SIREN_FOOD,t10.SIREN_HOUSING,t10.SIREN_TRANSPORTATION,
t10.SIREN_ANY_SN,t10.COUNT_SIREN_SN 
FROM temp0 t1 
LEFT JOIN cov_tested t2 ON t2.person_id=t1.person_id 
LEFT JOIN cov_positive t3 ON t3.person_id=t1.person_id 
LEFT JOIN hosp t4 ON t4.person_id=t1.person_id 
LEFT JOIN vent t5 ON t5.person_id=t1.person_id 
LEFT JOIN dead t6 ON t6.person_id=t1.person_id 
LEFT JOIN hosp_cov t7 ON t7.person_id=t1.person_id 
LEFT JOIN dead_cov t8 ON t8.person_id=t1.person_id
LEFT JOIN comorb_charl_elix t9 ON t9.person_id=t1.person_id 
LEFT JOIN siren_sn t10 ON t10.person_id=t1.person_id
;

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

UPDATE cov_patient 
SET cov_positive_in_ip_ecmo=0 WHERE cov_positive_in_ip_ecmo IS NULL;

select * from cov_patient limit 10;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Patient Level Counts
-- MAGIC **Inclusion Criteria**
-- MAGIC
-- MAGIC Patients were included if the following conditions were met:
-- MAGIC   1. No missing/invalid value for Age (DOB): >2022 or <1900
-- MAGIC   2. 1+ valid Census tract recorded in the State of Maryland
-- MAGIC   3. 1+ valid encounter between 3/1/2019 and 3/1/2021
-- MAGIC
-- MAGIC **Patient Demographics**
-- MAGIC
-- MAGIC Additionally, we defined mutually exclusive categories for patient gender and race:
-- MAGIC * Gender: 
-- MAGIC   * M: Male, male, m or M
-- MAGIC   * F: Female, female, f or F
-- MAGIC   * U: Unknown, unknown, u, U, o, O, undefined, null, or all other values
-- MAGIC * Race:
-- MAGIC   * IF ethnicity_source_value='HISPANIC' THEN race='HISPANIC'
-- MAGIC   * IF race_source_value='TWO OR MORE RACES' 
-- MAGIC     OR race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' 
-- MAGIC     OR race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' 
-- MAGIC     OR race_source_value='OTHER' 
-- MAGIC     OR race_source_value='MISSING' THEN race='OTHER_UNKNOWN' 
-- MAGIC     ELSE race=race_source_value (i.e. 'WHITE','BLACK OR AFRICAN AMERICAN', 'ASIAN')

-- COMMAND ----------

-- DBTITLE 1,Proportion by Test-Positivity
select count(distinct(person_id)),
case when cov_positive=1 then 'positive' else 'neg/unk' end as cov_positive, 
case when cov_tested=1 then 'tested' else 'not tested' end as cov_tested
from cov_patient group by cov_positive,cov_tested;

-- COMMAND ----------

-- DBTITLE 1,Count of Tested Patients by Race and Positivity
select count(distinct(person_id)),
case when cov_positive=1 then "pos" else "neg" end as cov_positive,
case when cov_tested=1 then "tested" else '' end as cov_tested,
race 
from cov_patient 
where cov_tested=1 
group by cov_positive,cov_tested,race;

-- COMMAND ----------

-- DBTITLE 1,Proportion of Tested Patients by Race and Positivity
select count(distinct(person_id)),
case when cov_positive=1 then "pos" else "neg" end as cov_positive,
case when cov_tested=1 then "tested" else '' end as cov_tested,
race 
from cov_patient 
where cov_tested=1 
group by cov_positive,cov_tested,race;

-- COMMAND ----------

-- DBTITLE 1,Unconditional Outcomes
select count(distinct(person_id)),
case when has_ip=1 then 'ip' else 'no ip' end as has_ip,
case when is_dead=1 then 'dead' else 'no dead' end as is_dead,
race
from cov_patient group by has_ip,is_dead,race;

-- COMMAND ----------

-- DBTITLE 1,Co-occurring Outcomes with COVID Positivity
select count(distinct(person_id)),
case when cov_positive_in_ip_any=1 then 'ip' else 'no ip' end as cov_positive_in_ip_any,
case when cov_positive_in_ip_dead=1 then 'ip death' else 'no death' end as cov_positive_in_ip_dead,
race
from cov_patient 
where cov_positive=1 
group by cov_positive_in_ip_any,cov_positive_in_ip_dead,race;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Encounter Level File

-- COMMAND ----------

drop table cov_encounter;
create table cov_encounter
(
encounter_id int,
person_id int,
gender varchar(50),
year_of_birth int,
race varchar(50),
visit_start_date date,
visit_end_date date,
visit_source_value varchar(250),
care_site_name varchar(250),
is_ip int,
is_ed int,
is_op int,
cov_start_date date,
cov_positive_in_ip int,
death_date date,
cov_positive_in_ip_dead int,
cov_positive_in_ip_vent int,
cov_positive_in_ip_ecmo int,
cov_positive_encounter int
);
insert into cov_encounter 
select t1.visit_occurrence_id as encounter_id,t1.person_id,
t2.gender,t2.year_of_birth,t2.race,
t1.visit_start_date,t1.visit_end_date,t1.visit_source_value,t1.care_site_name,
case when t1.visit_source_value="Inpatient" OR t1.visit_source_value="Inpatient with ED" then 1 else 0 end as is_ip,
case when t1.visit_source_value="Outpatient with ED" OR t1.visit_source_value="Inpatient with ED" then 1 else 0 end as is_ed,
case when t1.visit_source_value="Outpatient" OR t1.visit_source_value="Outpatient with ED" then 1 else 0 end as is_op,
t4.start_date as cov_start_date,t3.cov_positive_in_ip_date as cov_positive_in_ip,t3.death_date,t3.cov_positive_in_ip_dead,t3.cov_positive_in_ip_vent,t3.cov_positive_in_ip_ecmo,
case when t4.start_date>=date_sub(t1.visit_start_date, 14) AND t4.start_date<=date_add(t1.visit_end_date, 7) then 1 else 0 end as cov_positive_encounter
from crisp_jan2022_update.visit_occurrence t1 
inner join cov_patient t2 on t2.person_id=t1.person_id 
left join hosp_date t3 on t3.encounter_id=t1.visit_occurrence_id 
left join cov_date t4 on t4.encounter_id=t1.visit_occurrence_id
where t1.visit_start_date>='2019-03-01' and t1.visit_start_date<='2021-03-01' 
group by t1.visit_occurrence_id,t1.person_id,t2.gender,t2.year_of_birth,t2.race,t1.visit_start_date,t1.visit_end_date,t1.visit_source_value,t1.care_site_name,
t4.start_date,t3.cov_positive_in_ip_date,t3.death_date,t3.cov_positive_in_ip_dead,t3.cov_positive_in_ip_vent,t3.cov_positive_in_ip_ecmo
;

UPDATE cov_encounter 
SET cov_positive_in_ip=0 WHERE cov_positive_in_ip IS NULL;

UPDATE cov_encounter 
SET cov_positive_in_ip_dead=0 WHERE cov_positive_in_ip_dead IS NULL;

UPDATE cov_encounter 
SET cov_positive_in_ip_vent=0 WHERE cov_positive_in_ip_vent IS NULL;

UPDATE cov_encounter 
SET cov_positive_in_ip_ecmo=0 WHERE cov_positive_in_ip_ecmo IS NULL;


-- COMMAND ----------

select * from cov_encounter where visit_start_date>='2019-12-01' and visit_start_date<='2019-12-30' and visit_source_value='Outpatient' limit 10000;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Encounter Level Validation

-- COMMAND ----------

select count(distinct(person_id)),cov_positive_encounter from cov_encounter group by cov_positive_encounter;
--we have encounter data on roughly half of patients testing positive between 3-2020 and 3-2021

-- COMMAND ----------

select count(distinct(person_id)),cov_positive from cov_patient group by cov_positive;

-- COMMAND ----------

select count(distinct(person_id)),cov_positive_in_ip_dead from cov_encounter group by cov_positive_in_ip_dead;
--we are getting all encounter data for patients identified as having cov_hosp

-- COMMAND ----------

select count(distinct(person_id)),cov_positive_in_ip_dead from cov_patient group by cov_positive_in_ip_dead;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Encounter Level Counts
-- MAGIC **Inclusion Criteria**
-- MAGIC
-- MAGIC Patients were included if the following conditions were met:
-- MAGIC   1. No missing/invalid value for Age (DOB): >2022 or <1900
-- MAGIC   2. 1+ valid Census tract recorded in the State of Maryland
-- MAGIC   3. 1+ valid encounter between 3/1/2019 and 3/1/2021
-- MAGIC
-- MAGIC **Patient Demographics**
-- MAGIC
-- MAGIC Additionally, we defined mutually exclusive categories for patient gender and race:
-- MAGIC * Gender: 
-- MAGIC   * M: Male, male, m or M
-- MAGIC   * F: Female, female, f or F
-- MAGIC   * U: Unknown, unknown, u, U, o, O, undefined, null, or all other values
-- MAGIC * Race:
-- MAGIC   * IF ethnicity_source_value='HISPANIC' THEN race='HISPANIC'
-- MAGIC   * IF race_source_value='TWO OR MORE RACES' 
-- MAGIC     OR race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' 
-- MAGIC     OR race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' 
-- MAGIC     OR race_source_value='OTHER' 
-- MAGIC     OR race_source_value='MISSING' THEN race='OTHER_UNKNOWN' 
-- MAGIC     ELSE race=race_source_value (i.e. 'WHITE','BLACK OR AFRICAN AMERICAN', 'ASIAN')

-- COMMAND ----------

-- DBTITLE 1,Count of COVID Encounters and Hospitalizations by Race
select count(distinct(encounter_id)),race,
case when cov_positive_encounter=1 then 'cov enc' else '' end as cov_positive_encounter,
case when cov_positive_in_ip=1 then 'cov hosp' else 'no hosp' end as cov_positive_in_ip 
from cov_encounter 
where visit_start_date>='2020-03-01' 
and cov_positive_encounter=1
group by race,cov_positive_encounter,cov_positive_in_ip
;

-- COMMAND ----------

-- DBTITLE 1,Count of COVID Hospitalizations and Deaths over Time
select count(distinct(encounter_id)),
case when cov_positive_in_ip=1 then 'cov hosp' else '' end as cov_positive_in_ip,
case when cov_positive_in_ip_dead=1 then 'ip death' else 'no death' end as cov_positive_in_ip_dead,
visit_start_date 
from cov_encounter
where cov_positive_in_ip=1
group by cov_positive_in_ip,cov_positive_in_ip_dead,visit_start_date;

-- COMMAND ----------

-- DBTITLE 1,Count of COVID Hospitalizations by Race over Time
select count(distinct(encounter_id)),race,
case when cov_positive_in_ip=1 then 'cov hosp' else NULL end as cov_positive_in_ip,
visit_start_date 
from cov_encounter
where cov_positive_in_ip=1
and (race='BLACK OR AFRICAN AMERICAN' OR race='WHITE' OR race='HISPANIC')
group by cov_positive_in_ip,race,visit_start_date;

-- COMMAND ----------

-- DBTITLE 1,Count of COVID Hospitalization Deaths by Race over Time
select count(distinct(encounter_id)),race,
case when cov_positive_in_ip_dead=1 then 'cov hosp death' else NULL end as cov_positive_in_ip_dead,
visit_start_date 
from cov_encounter
where cov_positive_in_ip_dead=1 
and (race='BLACK OR AFRICAN AMERICAN' OR race='WHITE' OR race='HISPANIC')
group by cov_positive_in_ip_dead,race,visit_start_date;

-- COMMAND ----------



-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Remove Unused

-- COMMAND ----------


