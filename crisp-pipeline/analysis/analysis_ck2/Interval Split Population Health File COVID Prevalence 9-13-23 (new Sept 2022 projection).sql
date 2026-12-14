-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Duplicate full epi_patient for Posterity

-- COMMAND ----------

-- DBTITLE 1,Set to a Duplicate Table Full epi_patient
/*
DROP TABLE epi_patient_hold;
CREATE TABLE epi_patient_hold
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
INSERT INTO epi_patient_hold 
select * from epi_patient;
*/

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # The 3-1-20 to 2-28-21 Interval

-- COMMAND ----------

-- DBTITLE 1,Build Components of 3-1-20 to 2-28-21 Interval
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
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<='2021-02-28'
GROUP BY t1.person_id,t2.concept_code 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<='2021-02-28'
GROUP BY t3.person_id,t2.concept_code 
UNION ALL
SELECT t4.person_id,1 as cov_positive 
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<='2021-02-28'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1
;
 
drop table cov_positive_ex;
create table cov_positive_ex 
(
person_id int,
cov_positive int
);
INSERT INTO cov_positive_ex 
SELECT person_id,max(cov_positive) AS cov_positive FROM temp1 WHERE cov_positive=1 GROUP BY person_id
;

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
WHERE t1.measurement_date>='2020-03-01' and t1.measurement_date<='2021-02-28'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t1.person_id,t2.concept_code
;
 
drop table cov_tested_ex;
create table cov_tested_ex 
(
person_id int,
cov_tested int
);
INSERT INTO cov_tested_ex 
select person_id, max(cov_tested) as cov_tested from temp3 group by person_id 
union all 
select person_id,1 as cov_tested from cov_positive where cov_positive=1
;

DROP TABLE dead_ex;
CREATE TABLE dead_ex
(
person_id int,
is_dead int
);
INSERT INTO dead_ex 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS is_dead 
FROM crisp_omop.death t1 
WHERE t1.death_date>='2020-03-01' and t1.death_date<='2021-02-28'
;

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
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<='2021-02-28'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<='2021-02-28'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<='2021-02-28'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;

drop table cov_date_ex;
create table cov_date_ex
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_date_ex 
SELECT * from temp1 where cov_positive=1 group by encounter_id,person_id,start_date,cov_positive
;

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
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<='2021-02-28'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<='2021-02-28'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<='2021-02-28'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;

drop table cov_positive_date_ex;
create table cov_positive_date_ex 
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_positive_date_ex 
SELECT person_id,max(cov_positive) AS cov_positive,start_date,encounter_id FROM temp1 WHERE cov_positive=1 GROUP BY person_id,encounter_id,start_date
;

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
WHERE t2.death_date>='2020-03-01' and t2.death_date<='2021-02-28'
;

drop table dead_cov_ex;
create table dead_cov_ex
(
person_id int,
cov_positive_dead int 
);
insert into dead_cov_ex 
select person_id,cov_positive_dead 
from temp1 
where cov_positive_dead=1
;



-- COMMAND ----------

-- DBTITLE 1,Generate epi_patient for 3-1-20 to 2-28-21 Interval
DROP TABLE epi_patient_mar20_feb21;
CREATE TABLE epi_patient_mar20_feb21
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
INSERT INTO epi_patient_mar20_feb21 
SELECT distinct(t1.person_id),t1.gender,t1.year_of_birth,t1.race,t1.geoid,
t2.cov_tested,t3.cov_positive,t6.is_dead,t8.cov_positive_dead 
FROM temp0 t1 
LEFT JOIN cov_tested_ex t2 ON t2.person_id=t1.person_id 
LEFT JOIN cov_positive_ex t3 ON t3.person_id=t1.person_id 
LEFT JOIN dead_ex t6 ON t6.person_id=t1.person_id 
LEFT JOIN dead_cov_ex t8 ON t8.person_id=t1.person_id 
--WHERE t2.cov_tested IS NOT NULL
;

UPDATE epi_patient_mar20_feb21 
SET cov_tested=0 WHERE cov_tested IS NULL;

UPDATE epi_patient_mar20_feb21 
SET cov_positive=0 WHERE cov_positive IS NULL;

UPDATE epi_patient_mar20_feb21 
SET is_dead=0 WHERE is_dead IS NULL;

UPDATE epi_patient_mar20_feb21 
SET cov_positive_dead=0 WHERE cov_positive_dead IS NULL;

select count(distinct(person_id)) from epi_patient_mar20_feb21 where cov_positive=1;

-- COMMAND ----------

-- DBTITLE 1,Build Geography Files on 3-1-20 to 2-28-21 Interval
drop table cov_block_group_mar20_feb21;
create table cov_block_group_mar20_feb21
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
insert into cov_block_group_mar20_feb21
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
from epi_patient_mar20_feb21 
where cov_tested=1 --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,12)
;

drop table cov_tract_mar20_feb21;
create table cov_tract_mar20_feb21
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
insert into cov_tract_mar20_feb21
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
from epi_patient_mar20_feb21 
where cov_tested=1 --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,11)
;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC # The 3-1-21 to 11-30-21 Interval

-- COMMAND ----------

-- DBTITLE 1,Build Components for 3-1-21 to 11-30-21 Interval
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
WHERE t1.condition_start_date>='2021-03-01' and t1.condition_start_date<='2021-11-30'
GROUP BY t1.person_id,t2.concept_code 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2021-03-01' and t3.observation_date<='2021-11-30'
GROUP BY t3.person_id,t2.concept_code 
UNION ALL
SELECT t4.person_id,1 as cov_positive 
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
WHERE t4.measurement_date>='2021-03-01' and t4.measurement_date<='2021-11-30'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1
;
 
drop table cov_positive_ex;
create table cov_positive_ex 
(
person_id int,
cov_positive int
);
INSERT INTO cov_positive_ex 
SELECT person_id,max(cov_positive) AS cov_positive FROM temp1 WHERE cov_positive=1 GROUP BY person_id
;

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
WHERE t1.measurement_date>='2021-03-01' and t1.measurement_date<='2021-11-30'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t1.person_id,t2.concept_code
;
 
drop table cov_tested_ex;
create table cov_tested_ex 
(
person_id int,
cov_tested int
);
INSERT INTO cov_tested_ex 
select person_id, max(cov_tested) as cov_tested from temp3 group by person_id 
union all 
select person_id,1 as cov_tested from cov_positive where cov_positive=1
;

DROP TABLE dead_ex;
CREATE TABLE dead_ex
(
person_id int,
is_dead int
);
INSERT INTO dead_ex 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS is_dead 
FROM crisp_omop.death t1 
;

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
WHERE t1.condition_start_date>='2021-03-01' and t1.condition_start_date<='2021-11-30'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2021-03-01' and t3.observation_date<='2021-11-30'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2021-03-01' and t4.measurement_date<='2021-11-30'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;

drop table cov_date_ex;
create table cov_date_ex
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_date_ex 
SELECT * from temp1 where cov_positive=1 group by encounter_id,person_id,start_date,cov_positive
;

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
WHERE t1.condition_start_date>='2021-03-01' and t1.condition_start_date<='2021-11-30'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2021-03-01' and t3.observation_date<='2021-11-30'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2021-03-01' and t4.measurement_date<='2021-11-30'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;

drop table cov_positive_date_ex;
create table cov_positive_date_ex 
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_positive_date_ex 
SELECT person_id,max(cov_positive) AS cov_positive,start_date,encounter_id FROM temp1 WHERE cov_positive=1 GROUP BY person_id,encounter_id,start_date
;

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
WHERE t2.death_date>='2021-03-01' and t2.death_date<='2021-11-30'
;

drop table dead_cov_ex;
create table dead_cov_ex
(
person_id int,
cov_positive_dead int 
);
insert into dead_cov_ex 
select person_id,cov_positive_dead 
from temp1 
where cov_positive_dead=1
;



-- COMMAND ----------

-- DBTITLE 1,Generate epi_patient for 3-1-21 to 11-30-21 Interval
DROP TABLE epi_patient_mar21_nov21;
CREATE TABLE epi_patient_mar21_nov21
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
INSERT INTO epi_patient_mar21_nov21 
SELECT distinct(t1.person_id),t1.gender,t1.year_of_birth,t1.race,t1.geoid,
t2.cov_tested,t3.cov_positive,t6.is_dead,t8.cov_positive_dead 
FROM temp0 t1 
LEFT JOIN cov_tested_ex t2 ON t2.person_id=t1.person_id 
LEFT JOIN cov_positive_ex t3 ON t3.person_id=t1.person_id 
LEFT JOIN dead_ex t6 ON t6.person_id=t1.person_id 
LEFT JOIN dead_cov_ex t8 ON t8.person_id=t1.person_id 
--WHERE t2.cov_tested IS NOT NULL
;

UPDATE epi_patient_mar21_nov21  
SET cov_tested=0 WHERE cov_tested IS NULL;

UPDATE epi_patient_mar21_nov21  
SET cov_positive=0 WHERE cov_positive IS NULL;

UPDATE epi_patient_mar21_nov21 
SET is_dead=0 WHERE is_dead IS NULL;

UPDATE epi_patient_mar21_nov21  
SET cov_positive_dead=0 WHERE cov_positive_dead IS NULL;

select count(distinct(person_id)) from epi_patient_mar21_nov21  where cov_positive=1;

-- COMMAND ----------

-- DBTITLE 1,Build Geography Files for 3-1-21 to 11-30-21 Interval
drop table cov_block_group_mar21_nov21;
create table cov_block_group_mar21_nov21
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
insert into cov_block_group_mar21_nov21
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
from epi_patient_mar21_nov21 
where cov_tested=1 --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,12)
;

drop table cov_tract_mar21_nov21;
create table cov_tract_mar21_nov21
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
insert into cov_tract_mar21_nov21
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
from epi_patient_mar21_nov21 
where cov_tested=1 --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,11)
;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC # The 12-1-21 to 8-31-22 Interval

-- COMMAND ----------

-- DBTITLE 1,Build Components for 12-1-21 to 8-31-22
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
WHERE t1.condition_start_date>='2021-12-01' and t1.condition_start_date<='2022-08-31'
GROUP BY t1.person_id,t2.concept_code 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2021-12-01' and t3.observation_date<='2022-08-31'
GROUP BY t3.person_id,t2.concept_code 
UNION ALL
SELECT t4.person_id,1 as cov_positive 
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id 
WHERE t4.measurement_date>='2021-12-01' and t4.measurement_date<='2022-08-31'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1
;
 
drop table cov_positive_ex;
create table cov_positive_ex 
(
person_id int,
cov_positive int
);
INSERT INTO cov_positive_ex 
SELECT person_id,max(cov_positive) AS cov_positive FROM temp1 WHERE cov_positive=1 GROUP BY person_id
;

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
WHERE t1.measurement_date>='2021-12-01' and t1.measurement_date<='2022-08-31'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
GROUP BY t1.person_id,t2.concept_code
;
 
drop table cov_tested_ex;
create table cov_tested_ex 
(
person_id int,
cov_tested int
);
INSERT INTO cov_tested_ex 
select person_id, max(cov_tested) as cov_tested from temp3 group by person_id 
union all 
select person_id,1 as cov_tested from cov_positive where cov_positive=1
;

DROP TABLE dead_ex;
CREATE TABLE dead_ex
(
person_id int,
is_dead int
);
INSERT INTO dead_ex 
SELECT DISTINCT(t1.person_id) AS person_id,1 AS is_dead 
FROM crisp_omop.death t1 
;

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
WHERE t1.condition_start_date>='2021-12-01' and t1.condition_start_date<='2022-08-31'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2021-12-01' and t3.observation_date<='2022-08-31'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2021-12-01' and t4.measurement_date<='2022-08-31'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;

drop table cov_date_ex;
create table cov_date_ex
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_date_ex 
SELECT * from temp1 where cov_positive=1 group by encounter_id,person_id,start_date,cov_positive
;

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
WHERE t1.condition_start_date>='2021-12-01' and t1.condition_start_date<='2022-08-31'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_omop.observation t3 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2021-12-01' and t3.observation_date<='2022-08-31'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_omop.measurement t4 
LEFT JOIN omop_vocab_20220204.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2021-12-01' and t4.measurement_date<='2022-08-31'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
AND (t4.measurement_source_value LIKE '%Positive' OR t4.measurement_source_value LIKE '%Abnormal' OR t4.measurement_source_value LIKE '%Detected' OR t4.value_source_value='Positive' OR t4.value_source_value='Abnormal' OR t4.value_source_value='Detected') 
GROUP BY t4.person_id,1,t4.measurement_date,t4.visit_occurrence_id
;

drop table cov_positive_date_ex;
create table cov_positive_date_ex 
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_positive_date_ex 
SELECT person_id,max(cov_positive) AS cov_positive,start_date,encounter_id FROM temp1 WHERE cov_positive=1 GROUP BY person_id,encounter_id,start_date
;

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
WHERE t2.death_date>='2021-12-01' and t2.death_date<='2022-08-31'
;

drop table dead_cov_ex;
create table dead_cov_ex
(
person_id int,
cov_positive_dead int 
);
insert into dead_cov_ex 
select person_id,cov_positive_dead 
from temp1 
where cov_positive_dead=1
;



-- COMMAND ----------

-- DBTITLE 1,Generate epi_patient for 12-1-21 to 8-31-22 Interval
DROP TABLE epi_patient_dec21_aug22;
CREATE TABLE epi_patient_dec21_aug22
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
INSERT INTO epi_patient_dec21_aug22 
SELECT distinct(t1.person_id),t1.gender,t1.year_of_birth,t1.race,t1.geoid,
t2.cov_tested,t3.cov_positive,t6.is_dead,t8.cov_positive_dead 
FROM temp0 t1 
LEFT JOIN cov_tested_ex t2 ON t2.person_id=t1.person_id 
LEFT JOIN cov_positive_ex t3 ON t3.person_id=t1.person_id 
LEFT JOIN dead_ex t6 ON t6.person_id=t1.person_id 
LEFT JOIN dead_cov_ex t8 ON t8.person_id=t1.person_id 
--WHERE t2.cov_tested IS NOT NULL
;

UPDATE epi_patient_dec21_aug22 
SET cov_tested=0 WHERE cov_tested IS NULL;

UPDATE epi_patient_dec21_aug22 
SET cov_positive=0 WHERE cov_positive IS NULL;

UPDATE epi_patient_dec21_aug22
SET is_dead=0 WHERE is_dead IS NULL;

UPDATE epi_patient_dec21_aug22  
SET cov_positive_dead=0 WHERE cov_positive_dead IS NULL;

select count(distinct(person_id)) from epi_patient_dec21_aug22  where cov_positive=1;

-- COMMAND ----------

-- DBTITLE 1,Build Geography Files for 12-1-21 to 8-31-22 Interval
drop table cov_block_group_dec21_aug22;
create table cov_block_group_dec21_aug22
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
insert into cov_block_group_dec21_aug22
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
from epi_patient_dec21_aug22 
where cov_tested=1 --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,12)
;

drop table cov_tract_dec21_aug22;
create table cov_tract_dec21_aug22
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
insert into cov_tract_dec21_aug22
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
from epi_patient_dec21_aug22 
where cov_tested=1 --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,11)
;


-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Check Contents
-- MAGIC
-- MAGIC We compare published counts of cases and deaths due to covid with those reflected in the NEDSS testing data. Note however that our definition for covid-related mortality may not be the same, nor as well verified given that they're based on dates of positivity and death overlapping within 30days. We do not have cause of death in our records.
-- MAGIC Additionally, counts of cases may be off slightly for situations where CRISP is not able to correctly re-identify patients OR there are patients from out of state who are using MD providers for testing. These situations are handled in our denominator selection process separately.

-- COMMAND ----------

-- DBTITLE 1,Patients in GeoFile Must Match # of TESTS!!!
select 'full' as period,sum(count_patients) as tests from cov_block_group 
union all
select 'time1' as period,sum(count_patients) as tests from cov_block_group_mar20_feb21 
union all
select 'time2' as period,sum(count_patients) as tests from cov_block_group_mar21_nov21 
union all
select 'time3' as period,sum(count_patients) as tests from cov_block_group_dec21_aug22 
;

/*ALL TRACTS ARE OK, THEY READ COUNT_PATIENTS AS TRUE DENOMINATOR: COUNT OF PATIENTS TESTED
select 'full' as period,sum(count_patients) as tests from cov_tract 
union all
select 'time1' as period,sum(count_patients) as tests from cov_tract_mar20_feb21 
union all
select 'time2' as period,sum(count_patients) as tests from cov_tract_mar21_nov21 
union all
select 'time3' as period,sum(count_patients) as tests from cov_tract_dec21_aug22 
;
*/

-- COMMAND ----------

-- DBTITLE 1,Tests
select 'full' as period,count(distinct(person_id)) as tests from epi_patient_hold where cov_tested=1 
union all
select 'time1' as period,count(distinct(person_id)) as tests from epi_patient_mar20_feb21 where cov_tested=1
union all
select 'time2' as period,count(distinct(person_id)) as tests from epi_patient_mar21_nov21 where cov_tested=1
union all
select 'time3' as period,count(distinct(person_id)) as tests from epi_patient_dec21_aug22 where cov_tested=1
;

-- COMMAND ----------

-- DBTITLE 1,Check Tests against Geo File
select 'full' as period,sum(count_cov_tested_patients) as tests from cov_block_group 
union all
select 'time1' as period,sum(count_cov_tested_patients) as tests from cov_block_group_mar20_feb21 
union all
select 'time2' as period,sum(count_cov_tested_patients) as tests from cov_block_group_mar21_nov21 
union all
select 'time3' as period,sum(count_cov_tested_patients) as tests from cov_block_group_dec21_aug22 
;

-- COMMAND ----------

-- DBTITLE 1,Cases
select 'full' as period,count(distinct(person_id)) as cases from epi_patient_hold where cov_positive=1
union all
select 'time1' as period,count(distinct(person_id)) as cases from epi_patient_mar20_feb21 where cov_positive=1
union all
select 'time2' as period,count(distinct(person_id)) as cases from epi_patient_mar21_nov21 where cov_positive=1
union all
select 'time3' as period,count(distinct(person_id)) as cases from epi_patient_dec21_aug22 where cov_positive=1
;

-- COMMAND ----------

-- DBTITLE 1,Check Cases against Geo File
select 'full' as period,sum(count_cov_positive_patients) as cases from cov_block_group 
union all
select 'time1' as period,sum(count_cov_positive_patients) as cases from cov_block_group_mar20_feb21 
union all
select 'time2' as period,sum(count_cov_positive_patients) as cases from cov_block_group_mar21_nov21 
union all
select 'time3' as period,sum(count_cov_positive_patients) as cases from cov_block_group_dec21_aug22 
;

-- COMMAND ----------

-- DBTITLE 1,Deaths
select 'full' as period,count(distinct(person_id)) as cases from epi_patient_hold where cov_positive_dead=1
union all
select 'time1' as period,count(distinct(person_id)) as cases from epi_patient_mar20_feb21 where cov_positive_dead=1
union all
select 'time2' as period,count(distinct(person_id)) as cases from epi_patient_mar21_nov21 where cov_positive_dead=1
union all
select 'time3' as period,count(distinct(person_id)) as cases from epi_patient_dec21_aug22 where cov_positive_dead=1
;

-- COMMAND ----------


