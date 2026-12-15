-- Databricks notebook source
select count(*) from crisp_omop.measurement

-- COMMAND ----------

--Primary key checks
select measurement_id, count(*)
from crisp_omop.measurement
group by measurement_id
having count(*) >1

-- COMMAND ----------

--Primary key checks
select observation_id, count(*)
from crisp_omop.observation
group by observation_id
having count(*) >1

-- COMMAND ----------

--Primary key checks
select location_id, count(*)
from crisp_omop.location
group by location_id
having count(*) >1

-- COMMAND ----------

select count(distinct(t1.person_id)) as count_persons FROM crisp_omop.person t1 inner join crisp_omop.location t2 on t2.location_id=t1.location_id;

-- COMMAND ----------

select count(*) from crisp_omop.location

-- COMMAND ----------

select count(*) from crisp_omop.person

-- COMMAND ----------

select count(distinct location_id) from crisp_omop.person

-- COMMAND ----------

select person_id,location_id from crisp_omop.person where person_id in (32860704,32880784,32929144,32946491,32952254,32998421)

-- COMMAND ----------

-- has geo id
SELECT distinct(t1.person_id),
CASE WHEN left(right(t2.location_source_value,15),2)=24 THEN 1 ELSE 0 END AS has_geo --t2.location_source_value
FROM crisp_omop.person t1 
left join crisp_omop.location t2 on t2.location_id=t1.location_id
;

-- COMMAND ----------

select count(distinct p.person_id) as person_in_procedure from crisp_omop.person p join crisp_omop.procedure_occurrence o on p.person_id=o.person_id

-- COMMAND ----------

