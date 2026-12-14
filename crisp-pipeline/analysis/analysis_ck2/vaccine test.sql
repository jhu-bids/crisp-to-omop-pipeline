-- Databricks notebook source
select * from crisp_jan2022_update.drug_exposure limit 1000;

-- COMMAND ----------

select count(distinct(person_id)),drug_source_value from crisp_jan2022_update.drug_exposure group by drug_source_value;

-- COMMAND ----------

select count(distinct(person_id)),year(drug_exposure_start_date) AS p_year,month(drug_exposure_start_date) from crisp_jan2022.drug_exposure where year(drug_exposure_start_date)>2019 group by year(drug_exposure_start_date),month(drug_exposure_start_date);

-- COMMAND ----------


