-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Population Health File Development
-- MAGIC This workbook documents the analytical file development for the COVID Population Health project and includes several data elements. These include
-- MAGIC   1. All patients tested for active COVID infection 
-- MAGIC   2. Patients with COVID infection 
-- MAGIC   3. Census Block Group and Tract
-- MAGIC   4. Race/Ethnicity Characteristics
-- MAGIC   5. Death and COVID related Death
-- MAGIC   6. ACS estimates and ADI
-- MAGIC   
-- MAGIC There are two analytical files for this work: 
-- MAGIC   * Patient level: denominator equal to has_test=1 and has_geo=1 and has a valid MD tract or block group
-- MAGIC   * Geography level: denominator equal to has_test=1 and has_geo=1 and has a valid MD tract or block group

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Creating Lookup Tables
-- MAGIC Look up tables for person_id and visi_occurrence_id (hereafter 'encounter_id') have been developed to assist with integrating information across OMOP tables and assembling the final patient or encounter level analytical tables. The process begins with cohort selection (patients) and ends with the integration of fields across various components. These include:
-- MAGIC   * Patient Demographics
-- MAGIC   * COVID Denominators (i.e. tested vs positive)
-- MAGIC   * Unconditional Outcome Markers (death)
-- MAGIC   * Co-occuring COVID+ and Outcomes (death)
-- MAGIC
-- MAGIC Note that outcomes related to healthcare utilization are omitted in this analysis due to lack of timeliness between HSCRC provided encounters, death and testing records. We would otherwise require the denominator to include has_enc=1.

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Cohort Selection and Patient Demographics
-- MAGIC **Inclusion Criteria**
-- MAGIC
-- MAGIC Patients were included if the following conditions were met:
-- MAGIC   1. No missing/invalid value for Age (DOB): >2022 or <1900
-- MAGIC   2. 1+ valid Census tract recorded in the State of Maryland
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
from crisp_omop.person
union all
select count(distinct(person_id)) as count,'excluded missing/invalid year of birth' as reason 
from crisp_omop.person where year_of_birth>2022 or year_of_birth<1900 or year_of_birth is null
union all
select count(distinct(t1.person_id)) as count,'excluded for missing/invalid geoid' as reason 
from crisp_omop.person t1 
left join crisp_omop.location t2 on t2.location_id=t1.location_id where left(t2.geoid,2)<>24 
union all
select count(distinct(t1.person_id)) as count,'final denominator' as reason 
from crisp_omop.person t1 
left join crisp_omop.location t2 on t2.location_id=t1.location_id 
where t1.year_of_birth<=2022 and year_of_birth>=1900 and year_of_birth is not null 
and left(t2.geoid,2)=24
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
when t1.race_source_value='TWO OR MORE RACES' or t1.race_source_value='NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' or t1.race_source_value='OTHER' or t1.race_source_value='AMERICAN INDIAN OR ALASKAN NATIVE' then 'OTHER' 
when t1.race_source_value='MISSING' or t1.race_source_value is NULL then 'UNKNOWN'
ELSE t1.race_source_value END AS race,
t3.geoid
from crisp_omop.person t1
left join crisp_omop.location t3 on t3.location_id=t1.location_id 
where t1.year_of_birth<=2022 and t1.year_of_birth>=1900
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

-- DBTITLE 1,cov_tested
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
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<'2022-09-01'
GROUP BY t1.person_id,t2.concept_code 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<'2022-09-01'
GROUP BY t3.person_id,t2.concept_code 
UNION ALL
SELECT t4.person_id,1 as cov_positive 
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<'2022-09-01'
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
 
drop table temp3;
create table temp3 
(
person_id int,
LOINC string,
cov_tested int
);
INSERT INTO temp3 
SELECT t1.person_id,t2.concept_code AS LOINC,1 AS cov_tested 
FROM crisp_omop.measurement t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' and t1.measurement_date<'2022-09-01'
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

-- DBTITLE 1,dead
DROP TABLE dead;
CREATE TABLE dead
(
person_id int,
is_dead int
);
INSERT INTO dead 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS is_dead 
FROM crisp_omop.death t1 
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Outcomes Coinciding with COVID Infection
-- MAGIC We further operationalized the definitions for hospitalization, ventilation and death as co-occurring with COVID infection according to some date parameter, indexed on the date of COVID detection. This parameter differed depending on whether the co-occurring marker was hospitalization, ventilation or death.
-- MAGIC
-- MAGIC **Definitions**
-- MAGIC
-- MAGIC The components of the above definitions are operationalized as follows:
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
FROM crisp_omop.condition_occurrence_domain_map t1
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t1.condition_source_concept_id 
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<'2022-09-01'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<'2022-09-01'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<'2022-09-01'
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

-- DBTITLE 1,cov_positive_date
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
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<'2022-09-01'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<'2022-09-01'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<'2022-09-01'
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

--select count(distinct(person_id)),cov_positive_dead from dead_cov group by cov_positive_dead;
--select * from dead_cov limit 100;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Patient Level File

-- COMMAND ----------

-- DBTITLE 1,epi_patient
DROP TABLE epi_patient;
CREATE TABLE epi_patient
(
person_id int,
gender varchar(50),
year_of_birth int,
race varchar(50),
geoid varchar(50),
cov_tested int,
cov_positive int,
is_dead int,
cov_positive_dead int
);
INSERT INTO epi_patient 
SELECT distinct(t1.person_id),t1.gender,t1.year_of_birth,t1.race,t1.geoid,
t2.cov_tested,t3.cov_positive,t6.is_dead,t8.cov_positive_dead 
FROM temp0 t1 
LEFT JOIN cov_tested t2 ON t2.person_id=t1.person_id 
LEFT JOIN cov_positive t3 ON t3.person_id=t1.person_id 
LEFT JOIN dead t6 ON t6.person_id=t1.person_id 
LEFT JOIN dead_cov t8 ON t8.person_id=t1.person_id 
--WHERE t2.cov_tested IS NOT NULL
;

UPDATE epi_patient 
SET cov_tested=0 WHERE cov_tested IS NULL;

UPDATE epi_patient 
SET cov_positive=0 WHERE cov_positive IS NULL;

UPDATE epi_patient 
SET is_dead=0 WHERE is_dead IS NULL;

UPDATE epi_patient 
SET cov_positive_dead=0 WHERE cov_positive_dead IS NULL;

select * from epi_patient limit 10;

-- COMMAND ----------

select count(distinct(person_id)),race from epi_patient group by race;

-- COMMAND ----------

select count(distinct(person_id)),cov_tested as patients from epi_patient group by cov_tested;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Geography Level File

-- COMMAND ----------

-- DBTITLE 1,cov_block_group
drop table cov_block_group;
create table cov_block_group
(
geoid varchar(50),
count_patients int,
count_male_patients int,
count_female_patients int,
median_patient_age double,
count_age_0_17_patients int,
count_age_18_34_patients int,
count_age_35_44_patients int,
count_age_45_54_patients int,
count_age_55_64_patients int,
count_age_65_74_patients int,
count_age_75_84_patients int,
count_age_gte_85_patients int,
count_white_patients int,
count_african_american_patients int,
count_hispanic_patients int,
count_white_positive_patients int,
count_african_american_positive_patients int,
count_hispanic_positive_patients int,
count_white_positive_dead_patients int,
count_african_american_positive_dead_patients int,
count_hispanic_positive_dead_patients int,
count_cov_tested_patients int,
count_cov_positive_patients int,
count_dead_patients int,
count_cov_positive_dead_patients int
);
insert into cov_block_group
select left(geoid,12) as geoid,
count(distinct(person_id)) as count_patients,
sum(case when gender='M' then 1 else 0 end) as count_male_patients,
sum(case when gender='F' then 1 else 0 end) as count_female_patients,
percentile(2022-year_of_birth,0.5) as median_patient_age,
sum(case when 2022-year_of_birth<18 then 1 else 0 end) count_age_0_17_patients,
sum(case when 2022-year_of_birth<35 and 2022-year_of_birth>=18 then 1 else 0 end) count_age_18_34_patients,
sum(case when 2022-year_of_birth<45 and 2022-year_of_birth>=35 then 1 else 0 end) count_age_35_44_patients,
sum(case when 2022-year_of_birth<55 and 2022-year_of_birth>=45 then 1 else 0 end) count_age_45_54_patients,
sum(case when 2022-year_of_birth<65 and 2022-year_of_birth>=55 then 1 else 0 end) count_age_55_64_patients,
sum(case when 2022-year_of_birth<75 and 2022-year_of_birth>=65 then 1 else 0 end) count_age_65_74_patients,
sum(case when 2022-year_of_birth<85 and 2022-year_of_birth>=75 then 1 else 0 end) count_age_75_84_patients,
sum(case when 2022-year_of_birth>=85 then 1 else 0 end) count_age_gte_85_patients,
sum(case when race='WHITE' then 1 else 0 end) as count_white_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' then 1 else 0 end) as count_african_american_patients,
sum(case when race='HISPANIC' then 1 else 0 end) as count_hispanic_patients,
sum(case when race='WHITE' and cov_positive=1 then 1 else 0 end) as count_white_positive_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' and cov_positive=1 then 1 else 0 end) as count_african_american_positive_patients,
sum(case when race='HISPANIC' and cov_positive=1 then 1 else 0 end) as count_hispanic_positive_patients,
sum(case when race='WHITE' and cov_positive_dead=1 then 1 else 0 end) as count_white_positive_dead_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' and cov_positive_dead=1 then 1 else 0 end) as count_african_american_positive_dead_patients,
sum(case when race='HISPANIC' and cov_positive_dead=1 then 1 else 0 end) as count_hispanic_positive_dead_patients,
sum(cov_tested) as count_cov_tested_patients,
sum(cov_positive) as count_cov_positive_patients,
sum(is_dead) as count_dead_patients,
sum(cov_positive_dead) as count_cov_positive_dead_patients
from epi_patient 
group by left(geoid,12)
;

select * from cov_block_group;

-- COMMAND ----------

-- DBTITLE 1,cov_tract
drop table cov_tract;
create table cov_tract
(
geoid varchar(50),
count_patients int,
count_male_patients int,
count_female_patients int,
median_patient_age double,
count_age_0_17_patients int,
count_age_18_34_patients int,
count_age_35_44_patients int,
count_age_45_54_patients int,
count_age_55_64_patients int,
count_age_65_74_patients int,
count_age_75_84_patients int,
count_age_gte_85_patients int,
count_white_patients int,
count_african_american_patients int,
count_hispanic_patients int,
count_white_positive_patients int,
count_african_american_positive_patients int,
count_hispanic_positive_patients int,
count_white_positive_dead_patients int,
count_african_american_positive_dead_patients int,
count_hispanic_positive_dead_patients int,
count_cov_tested_patients int,
count_cov_positive_patients int,
count_dead_patients int,
count_cov_positive_dead_patients int
);
insert into cov_tract
select left(geoid,11) as geoid,
count(distinct(person_id)) as count_patients,
sum(case when gender='M' then 1 else 0 end) as count_male_patients,
sum(case when gender='F' then 1 else 0 end) as count_female_patients,
percentile(2022-year_of_birth,0.5) as median_patient_age,
sum(case when 2022-year_of_birth<18 then 1 else 0 end) count_age_0_17_patients,
sum(case when 2022-year_of_birth<35 and 2022-year_of_birth>=18 then 1 else 0 end) count_age_18_34_patients,
sum(case when 2022-year_of_birth<45 and 2022-year_of_birth>=35 then 1 else 0 end) count_age_35_44_patients,
sum(case when 2022-year_of_birth<55 and 2022-year_of_birth>=45 then 1 else 0 end) count_age_45_54_patients,
sum(case when 2022-year_of_birth<65 and 2022-year_of_birth>=55 then 1 else 0 end) count_age_55_64_patients,
sum(case when 2022-year_of_birth<75 and 2022-year_of_birth>=65 then 1 else 0 end) count_age_65_74_patients,
sum(case when 2022-year_of_birth<85 and 2022-year_of_birth>=75 then 1 else 0 end) count_age_75_84_patients,
sum(case when 2022-year_of_birth>=85 then 1 else 0 end) count_age_gte_85_patients,
sum(case when race='WHITE' then 1 else 0 end) as count_white_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' then 1 else 0 end) as count_african_american_patients,
sum(case when race='HISPANIC' then 1 else 0 end) as count_hispanic_patients,
sum(case when race='WHITE' and cov_positive=1 then 1 else 0 end) as count_white_positive_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' and cov_positive=1 then 1 else 0 end) as count_african_american_positive_patients,
sum(case when race='HISPANIC' and cov_positive=1 then 1 else 0 end) as count_hispanic_positive_patients,
sum(case when race='WHITE' and cov_positive_dead=1 then 1 else 0 end) as count_white_positive_dead_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' and cov_positive_dead=1 then 1 else 0 end) as count_african_american_positive_dead_patients,
sum(case when race='HISPANIC' and cov_positive_dead=1 then 1 else 0 end) as count_hispanic_positive_dead_patients,
sum(cov_tested) as count_cov_tested_patients,
sum(cov_positive) as count_cov_positive_patients,
sum(is_dead) as count_dead_patients,
sum(cov_positive_dead) as count_cov_positive_dead_patients
from epi_patient 
where cov_tested=1 --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,11)
;

select * from cov_tract;

-- COMMAND ----------

SELECT * FROM cov_tract limit(100);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Link GSAP Data

-- COMMAND ----------

select t1.*,t2.*
from cov_block_group t1 
left join default.gsap_vars_bg_all_states2019 t2 on t2.geoid=t1.geoid
limit 100;

-- COMMAND ----------

-- DBTITLE 1,Load block group level merged data
-- MAGIC %r
-- MAGIC library(SparkR)
-- MAGIC d1<-SparkR::sql("select t1.*,t2.*
-- MAGIC from cov_block_group t1 
-- MAGIC left join default.gsap_vars_bg_all_states2019 t2 on t2.geoid=t1.geoid;")
-- MAGIC d1<-as.data.frame(d1)
-- MAGIC
-- MAGIC d1$cov_prev<-100000*(d1$count_cov_positive_patients/d1$total_population)
-- MAGIC d1$cov_prev_white<-100000*(d1$count_white_positive_patients/d1$caucasian_alone)
-- MAGIC d1$cov_prev_african_american<-100000*(d1$count_african_american_positive_patients/d1$african_american_alone)
-- MAGIC d1$cov_death_prev_white<-100000*(d1$count_white_positive_dead_patients/d1$caucasian_alone)
-- MAGIC d1$cov_death_prev_african_american<-100000*(d1$count_african_american_positive_dead_patients/d1$african_american_alone)
-- MAGIC
-- MAGIC d1$cov_cfr<-d1$count_cov_positive_dead_patients/d1$count_cov_positive_patients
-- MAGIC d1$cov_cfr_white<-(d1$count_white_positive_dead_patients/d1$count_white_positive_patients)
-- MAGIC d1$cov_cfr_african_american<-(d1$count_african_american_positive_dead_patients/d1$count_african_american_positive_patients)
-- MAGIC
-- MAGIC str(d1)

-- COMMAND ----------

-- DBTITLE 1,Load tract level merged data
-- MAGIC %r
-- MAGIC library(SparkR)
-- MAGIC d1<-SparkR::sql("select t1.*,t2.*
-- MAGIC from cov_tract t1 
-- MAGIC left join default.gsap_vars_tract_all_states2019 t2 on t2.geoid=t1.geoid;")
-- MAGIC d1<-as.data.frame(d1)
-- MAGIC
-- MAGIC d1$cov_prev<-100000*(d1$count_cov_positive_patients/d1$total_population)
-- MAGIC d1$cov_prev_white<-100000*(d1$count_white_positive_patients/d1$caucasian_alone)
-- MAGIC d1$cov_prev_african_american<-100000*(d1$count_african_american_positive_patients/d1$african_american_alone)
-- MAGIC d1$cov_prev_hispanic<-100000*(d1$count_hispanic_positive_patients/d1$latinx)
-- MAGIC d1$cov_death_prev_white<-100000*(d1$count_white_positive_dead_patients/d1$caucasian_alone)
-- MAGIC d1$cov_death_prev_african_american<-100000*(d1$count_african_american_positive_dead_patients/d1$african_american_alone)
-- MAGIC d1$cov_death_prev_hispanic<-100000*(d1$count_hispanic_positive_dead_patients/d1$latinx)
-- MAGIC
-- MAGIC d1$cov_cfr<-d1$count_cov_positive_dead_patients/d1$count_cov_positive_patients
-- MAGIC d1$cov_cfr_white<-(d1$count_white_positive_dead_patients/d1$count_white_positive_patients)
-- MAGIC d1$cov_cfr_african_american<-(d1$count_african_american_positive_dead_patients/d1$count_african_american_positive_patients)
-- MAGIC d1$cov_cfr_hispanic<-(d1$count_hispanic_positive_dead_patients/d1$count_hispanic_positive_patients)
-- MAGIC
-- MAGIC cuts<-quantile(na.omit(as.numeric(d1$rnk_nat_prc)),c(0.25,0.5,0.75))
-- MAGIC d1$nat_rnk_adi_quartile<-ifelse(d1$rnk_nat_prc<=cuts[[1]],"1st",
-- MAGIC                                ifelse(d1$rnk_nat_prc<=cuts[[2]],"2nd",
-- MAGIC                                      ifelse(d1$rnk_nat_prc<=cuts[[3]],"3rd",
-- MAGIC                                            ifelse(d1$rnk_nat_prc>cuts[[3]],"4th",NA))))
-- MAGIC d1$nat_rnk_adi_quartile<-factor(d1$nat_rnk_adi_quartile,ordered=T,levels=c("1st","2nd","3rd","4th"))
-- MAGIC cuts<-quantile(na.omit(d1$cov_prev),c(0.25,0.5,0.75))
-- MAGIC d1$md_cov_prev_quartile<-ifelse(d1$cov_prev<=cuts[[1]],"1st",
-- MAGIC                                 ifelse(d1$cov_prev<=cuts[[2]],"2nd",
-- MAGIC                                        ifelse(d1$cov_prev<=cuts[[3]],"3rd",
-- MAGIC                                               ifelse(d1$cov_prev>cuts[[3]],"4th",NA))))
-- MAGIC d1$md_cov_prev_quartile<-factor(d1$md_cov_prev_quartile,ordered=T,levels=c("1st","2nd","3rd","4th"))
-- MAGIC #summary(as.factor(d1$md_cov_prev_quartile))
-- MAGIC
-- MAGIC str(d1)

-- COMMAND ----------

-- DBTITLE 1,Covariance with RNK_NAT_PRC ADI
-- MAGIC %r
-- MAGIC #d1$count_cov_positive_patients<-as.numeric(d1$count_cov_postive_patients)
-- MAGIC #d1$rnk_nat_prc<-as.numeric(d1$rnk_nat_prc)
-- MAGIC
-- MAGIC cor.test(100000*(d1$count_cov_positive_patients/d1$total_population),as.numeric(d1$rnk_nat_prc),method="spearman")
-- MAGIC

-- COMMAND ----------

-- DBTITLE 1,Additional Libraries and Functions in R
-- MAGIC %r
-- MAGIC library(tidyr)
-- MAGIC library(stringr)
-- MAGIC library(knitr)
-- MAGIC library(ggplot2)
-- MAGIC library(gridExtra)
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

-- DBTITLE 1,Tract Level Descriptives
-- MAGIC %r
-- MAGIC

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Remove Unused

-- COMMAND ----------


