-- Databricks notebook source
research_patient_key as person_id,
vaccination_date as drug_exposure_start_date,
case when vaccinine.manufacturer='MOD' then 37003518
 when vaccinine.manufacturer='PFR' then 37003436
 when vaccinine.manufacturer='JSN' then 739906
 else 0 end as drug_concept_id,
case when vaccinine.manufacturer='MOD' then 'Moderna' 
 when vaccinine.manufacturer= 'PFR' then 'Pfizer'
 when vaccinine.manufacturer='JSN' then 'Janssen' 
 else 0 end as drug_source_value,