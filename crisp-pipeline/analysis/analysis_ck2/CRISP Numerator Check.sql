-- Databricks notebook source
-- MAGIC %md
-- MAGIC #CRISP Numerator Check
-- MAGIC
-- MAGIC The purpose of this notebook is to determine whether the counts for tested and positive individuals matches what is expected from the CRISP workgroup on this project. We continue to use the definitions being developed as part of the ICTR workgroup for this check on numerators.

-- COMMAND ----------

-- DBTITLE 1,Full and Clean Denominators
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
select count(distinct(t1.person_id)) as count,'final denominator' as reason 
from crisp_jan2022_update.person t1 
left join crisp_jan2022_update.location t2 on t2.location_id=t1.location_id 
where t1.year_of_birth<=2022 and year_of_birth>=1900 and year_of_birth is not null 
and left(t2.geoid,2)=24
;

-- COMMAND ----------

-- DBTITLE 1,Numerator 3-1-2020 to 1-31-2022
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
WHERE t1.condition_start_date>='2020-03-01' and t1.condition_start_date<='2022-01-31'
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_jan2022_update.observation t3 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' and t3.observation_date<='2022-01-31'
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_jan2022_update.measurement t4 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' and t4.measurement_date<='2022-01-31'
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

-- DBTITLE 1,Count COVID Positive vs Negative in 3-1-2020 to 1-31-2022
select count(distinct(person_id)),cov_positive from temp1 group by cov_positive;

-- COMMAND ----------

-- DBTITLE 1,Count of COVID Tests Taken 3-1-2020 to 1-31-2022
select count(distinct(t1.measurement_id)) from crisp_jan2022_update.measurement t1 
left join omop_vocab.concept t2 on t2.concept_id=t1.measurement_source_concept_id 
WHERE t1.measurement_date>='2020-03-01' and t1.measurement_date<='2022-01-31'
AND t2.concept_code IN ('41000-1','41003-5','41005-0','41009-2','41454-0','41458-1','41459-9','62423-9','82161-1','82162-9','82163-7','82164-5','88615-0','94306-8','94307-6','94308-4','94309-2','94314-2','94315-9','94316-7','94479-3','94480-1','94481-9','94482-7','94500-6','94502-2','94507-1','94508-9','94531-1','94532-9','94533-7','94534-5','94547-7','94558-4','94559-2','94562-6','94563-4','94564-2','94565-9','94639-2','94640-0','94641-8','94642-6','94646-7','94660-8','94745-7','94756-4','94757-2','94758-0','94759-8','94760-6','94761-4','94762-2','94763-0','94766-3','94767-1','94768-9','94822-4','94845-5','95125-1','95209-3','95406-5','95409-9','95411-5','95416-4','95424-8','95425-5','95521-1','95522-9','95542-7','95608-6','95609-4','95823-1','95824-9','95825-6','95826-4','95970-0','95971-8','96091-4','96094-8','96119-3','96120-1','96121-9','96122-7','96123-5','96448-6','96603-6','96752-1','96763-8','96764-6','96765-3','96797-6','96829-7','96957-6','96958-4','96986-5','97097-0','97098-8','98069-8','98080-5','98131-6','98132-4','98493-0','98494-8','99596-9','99597-7','99772-6') 
;

-- COMMAND ----------

-- DBTITLE 1,Numerator 3-1-2020 to End of Data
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
WHERE t1.condition_start_date>='2020-03-01' 
GROUP BY t1.person_id,t2.concept_code,t1.visit_occurrence_id,t1.condition_start_date 
UNION ALL 
SELECT t3.person_id,
CASE WHEN t2.concept_code IN ('U07.1','B34.2','J12.81','J12.82','B97.29','B97.21') 
THEN 1 ELSE 0 END AS cov_positive,
t3.observation_date as start_date, t3.visit_occurrence_id as encounter_id 
FROM crisp_jan2022_update.observation t3 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t3.observation_source_concept_id 
WHERE t3.observation_date>='2020-03-01' 
GROUP BY t3.person_id,t2.concept_code, t3.observation_date,t3.visit_occurrence_id
UNION ALL
SELECT t4.person_id,1 as cov_positive, 
t4.measurement_date as start_date, t4.visit_occurrence_id as encounter_id  
FROM crisp_jan2022_update.measurement t4 
LEFT JOIN omop_vocab.concept t2 ON t2.concept_id=t4.measurement_source_concept_id
WHERE t4.measurement_date>='2020-03-01' 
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


