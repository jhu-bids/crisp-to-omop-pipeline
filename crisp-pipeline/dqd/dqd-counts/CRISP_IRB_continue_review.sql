-- Databricks notebook source
use crisp_sep2022

-- COMMAND ----------

select gender, count(*) as cnt
from patient
group by gender

-- COMMAND ----------

-- result for Sept. 2022 from crisp dataset
select gender, 'child' as age_cat, count(distinct research_patient_key) as ct from crisp_sep2022.patient
where gender in ('M','F') and split(DOB,'/')[1] > 2002
group by gender
union
select gender, 'adult' as age_cat, count(distinct research_patient_key) as ct from crisp_sep2022.patient
where gender in ('M','F') and split(DOB,'/')[1] <= 2002
group by gender;

-- COMMAND ----------

select * from crisp_sep2021.person limit 100;

-- COMMAND ----------

-- result for Sept. 2021 from omop dataset
select mapped_gender as gender, 'child' as age_cat, count(distinct person_id) as ct 
from crisp_sep2021.person 
where year_of_birth > 2001 and mapped_gender in ('M','F')
group by mapped_gender
union
select mapped_gender as gender, 'adult' as age_cat, count(distinct person_id) as ct 
from crisp_sep2021.person 
where year_of_birth <= 2001 and mapped_gender in ('M','F')
group by mapped_gender;

-- COMMAND ----------

-- result for april. 2021 from omop dataset
select mapped_gender as gender, 'child' as age_cat, count(distinct person_id) as ct 
from crisp_apr2021.person 
where year_of_birth > 2001 and mapped_gender in ('M','F')
group by mapped_gender
union
select mapped_gender as gender, 'adult' as age_cat, count(distinct person_id) as ct 
from crisp_apr2021.person 
where year_of_birth <= 2001 and mapped_gender in ('M','F')
group by mapped_gender;

-- COMMAND ----------

select * from patient limit 100;

-- COMMAND ----------

select split(DOB,'/')[1] as new_year from patient limit 100;

-- COMMAND ----------

use crisp_june2022

-- COMMAND ----------

select gender, 'child' as age_cat, count(distinct research_patient_key) as ct from crisp_june2022.patient
where gender in ('M','F') and split(DOB,'/')[1] > 2002
group by gender
union
select gender, 'adult' as age_cat, count(distinct research_patient_key) as ct from crisp_june2022.patient
where gender in ('M','F') and split(DOB,'/')[1] <= 2002
group by gender;


-- COMMAND ----------

