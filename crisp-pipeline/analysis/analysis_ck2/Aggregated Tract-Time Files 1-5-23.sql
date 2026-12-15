-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Aggregation of Tract-Time COVID-19 Features
-- MAGIC The purpose of this document is to aggregate counts of COVID-19 Testing, Cases and COVID-19 Related Deaths to Census Tract level of analysis and Tract-Date level for subsequent geospatio-temporal clustering and analysis. For the purposes of this work, we resume use of the 3/1/20 to 3/1/21 denominator of patients tested with valid tract information in the state of Maryland. We use the +/- 30 day window around date of death and date of COVID-19 positivity to determine COVID-19 related death.

-- COMMAND ----------

-- DBTITLE 1,Full Tract Aggregation
select t1.*,t2.*
from cov_tract t1 
left join default.gsapvars_tract_all_states t2 on t2.geoid=t1.geoid
;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC **Note:** there is an interesting issue where MD is supposed to have 1406 Census tracts (confirmed through ACS data and US Census), but for some reason 1584 are listed in these data. Only 1394/1406 are linkable between data sets and there is little understanding right now on what the 172 other tracts reflect. Right now, we can only confirm that the string length of 11 is used in both data sets and we have reliable estimates for where linkage exists. 

-- COMMAND ----------

-- DBTITLE 1,Index Testing Dates and Results
drop table cov_tested_date;
create table cov_tested_date 
(
person_id int,
cov_positive int,
start_date date,
encounter_id int
);
INSERT INTO cov_tested_date 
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

select * from cov_tested_date limit 100;

-- COMMAND ----------

-- DBTITLE 1,Index Death Dates and Death due to COVID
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
left join crisp_jan2022_update.death t2 on t1.person_id=t2.person_id 
where t2.death_date>=date_sub(t1.start_date,30) and t2.death_date<=date_add(t1.start_date,30) 
;

select * from temp1;

-- COMMAND ----------

-- DBTITLE 1,Forming a Patient-Date Level Record of Outcomes
drop table temp3;
create table temp3 
(
person_id int,
start_date date,
geoid varchar(50),
race varchar(50),
gender varchar(12),
year_of_birth int,
cov_positive int,
cov_tested int,
cov_positive_dead int,
death_date date
);
insert into temp3
select t1.person_id,t1.start_date,t2.geoid,t2.race,t2.gender,t2.year_of_birth,
max(t1.cov_positive) as cov_positive, 1 as cov_tested, t3.cov_positive_dead as cov_death,t3.death_date 
from cov_tested_date t1 
left join epi_patient t2 on t2.person_id=t1.person_id 
left join temp1 t3 on t3.person_id=t1.person_id and t3.cov_start_date=t1.start_date 
group by t1.person_id,t1.start_date,t2.geoid,t2.race,t2.gender,t2.year_of_birth,t3.cov_positive_dead,t3.death_date
;


-- COMMAND ----------

-- DBTITLE 1,Full Tract-Date Aggregation
drop table cov_tract_date;
create table cov_tract_date
(
geoid varchar(50),
date_obs date,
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
count_cov_positive_dead_patients int
);
insert into cov_tract_date
select left(geoid,11) as geoid,
start_date as date_obs,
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
sum(cov_positive_dead) as count_cov_positive_dead_patients
from temp3 
where cov_tested=1 and geoid is not NULL --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,11),start_date
;

update cov_tract_date set count_cov_positive_dead_patients=0 where count_cov_positive_dead_patients is NULL;

select * from cov_tract_date;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC There are some analyses in which it is desireable to count only a single instance of test-positivity per person, rather than multiple positive tests per person. In this case, we revert to a patient level of indexing positive cases.
-- MAGIC
-- MAGIC **DEPRECATED BELOW FOR NOW**

-- COMMAND ----------

-- DBTITLE 1,Forming a Patient-'Date of first positivity' Level Record of Outcomes
drop table temp4;
create table temp4 
(
person_id int,
first_pos_date date,
geoid varchar(50),
race varchar(50),
gender varchar(12),
year_of_birth int,
cov_positive int,
cov_positive_dead int,
death_date date
);
insert into temp4 
select t1.person_id,min(t1.start_date) as first_pos_date,t2.geoid,t2.race,t2.gender,t2.year_of_birth,
max(t1.cov_positive) as cov_positive, t3.cov_positive_dead as cov_death,t3.death_date 
from cov_tested_date t1 
left join epi_patient t2 on t2.person_id=t1.person_id 
left join temp1 t3 on t3.person_id=t1.person_id and t3.cov_start_date=t1.start_date 
where t1.cov_positive=1 
group by t1.person_id,t2.geoid,t2.race,t2.gender,t2.year_of_birth,t3.cov_positive_dead,t3.death_date
;
--select * from temp4 limit 1000;

-- COMMAND ----------

-- DBTITLE 1,Patient Level First Positive Date
drop table cov_tract_first_pos;
create table cov_tract_first_pos
(
geoid varchar(50),
first_pos_date date,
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
count_white_positive_patients int,
count_african_american_positive_patients int,
count_hispanic_positive_patients int,
count_white_positive_dead_patients int,
count_african_american_positive_dead_patients int,
count_hispanic_positive_dead_patients int,
count_cov_positive_patients int,
count_cov_positive_dead_patients int
);
insert into cov_tract_first_pos
select left(geoid,11) as geoid,
first_pos_date,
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
sum(case when race='WHITE' and cov_positive=1 then 1 else 0 end) as count_white_positive_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' and cov_positive=1 then 1 else 0 end) as count_african_american_positive_patients,
sum(case when race='HISPANIC' and cov_positive=1 then 1 else 0 end) as count_hispanic_positive_patients,
sum(case when race='WHITE' and cov_positive_dead=1 then 1 else 0 end) as count_white_positive_dead_patients,
sum(case when race='BLACK OR AFRICAN AMERICAN' and cov_positive_dead=1 then 1 else 0 end) as count_african_american_positive_dead_patients,
sum(case when race='HISPANIC' and cov_positive_dead=1 then 1 else 0 end) as count_hispanic_positive_dead_patients,
sum(cov_positive) as count_cov_positive_patients,
sum(cov_positive_dead) as count_cov_positive_dead_patients
from temp4 
where geoid is not NULL --this makes it such that the selected denominator is accurate for 1 year obs covid tested individuals w/ valid geoid
group by left(geoid,11),first_pos_date
;

update cov_tract_first_pos set count_cov_positive_dead_patients=0 where count_cov_positive_dead_patients is NULL;

select * from cov_tract_first_pos;

-- COMMAND ----------

