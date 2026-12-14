-- Databricks notebook source
CREATE WIDGET TEXT NewdatabaseName DEFAULT "";

-- COMMAND ----------

CREATE DATABASE IF NOT EXISTS ${NewdatabaseName} LOCATION '/mnt/jhsph/warehouse/${NewdatabaseName}.db';

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.care_site deep clone crisp_omop.care_site;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.condition_occurrence_domain_map deep clone crisp_omop.condition_occurrence_domain_map;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.crisp_covid_correction deep clone crisp_omop.crisp_covid_correction;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.cvlab_ext deep clone crisp_omop.cvlab_ext;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.death deep clone crisp_omop.death;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.drug_exposure deep clone crisp_omop.drug_exposure;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.location deep clone crisp_omop.location;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.manifest deep clone crisp_omop.manifest;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.measurement deep clone crisp_omop.measurement;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.observation deep clone crisp_omop.observation;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.person deep clone crisp_omop.person;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.procedure_occurrence deep clone crisp_omop.procedure_occurrence;

-- COMMAND ----------

CREATE or replace TABLE ${NewdatabaseName}.visit_occurrence deep clone crisp_omop.visit_occurrence;

-- COMMAND ----------



-- COMMAND ----------

