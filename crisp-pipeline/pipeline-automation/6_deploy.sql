-- Databricks notebook source
CREATE WIDGET TEXT databaseName DEFAULT "";

-- COMMAND ----------

-- Copy OMOP tables into deploy database
CREATE TABLE crisp_omop.care_site SELECT * FROM ${databaseName}.care_site;

-- COMMAND ----------

CREATE TABLE crisp_omop.cvlab_ext SELECT * FROM ${databaseName}.cvlab_ext;

-- COMMAND ----------

CREATE TABLE crisp_omop.condition_occurrence_domain_map SELECT * FROM ${databaseName}.condition_occurrence_domain_map;

-- COMMAND ----------

CREATE TABLE crisp_omop.death SELECT * FROM ${databaseName}.death;

-- COMMAND ----------

CREATE TABLE crisp_omop.drug_exposure SELECT * FROM ${databaseName}.drug_exposure;

-- COMMAND ----------

CREATE TABLE crisp_omop.location SELECT * FROM ${databaseName}.location;

-- COMMAND ----------

CREATE TABLE crisp_omop.measurement SELECT * FROM ${databaseName}.measurement;

-- COMMAND ----------

CREATE TABLE crisp_omop.observation SELECT * FROM ${databaseName}.observation;

-- COMMAND ----------

CREATE TABLE crisp_omop.person SELECT * FROM ${databaseName}.person;

-- COMMAND ----------

CREATE TABLE crisp_omop.procedure_occurrence SELECT * FROM ${databaseName}.procedure_occurrence;

-- COMMAND ----------

CREATE TABLE crisp_omop.visit_occurrence SELECT * FROM ${databaseName}.visit_occurrence;

-- COMMAND ----------

-- Create manifest table indicates which database the deploy database is currently usin

-- COMMAND ----------

CREATE or replace TABLE crisp_omop.Manifest (DatabaseName String, 
ProcessedDate Date,
min_condition_start_date Date, 
max_condition_start_date Date,
min_procedure_date Date, 
max_procedure_date Date,
min_drug_exposure_start_date Date, 
max_drug_exposure_start_date Date)

-- COMMAND ----------

insert into crisp_omop.Manifest 
select 'crisp_08sept2022' as DatabaseName, 
current_date() as ProcessedDate,
'2018-01-01' as min_condition_start_date,
'2022-06-30' as max_condition_start_date,
'2010-07-09' as min_procedure_date,
'2023-04-25' as max_procedure_date,
'1928-11-04' as min_drug_exposure_start_date,
'2022-08-22' as max_drug_exposure_start_date



-- COMMAND ----------

select * from crisp_omop.Manifest 

-- COMMAND ----------

