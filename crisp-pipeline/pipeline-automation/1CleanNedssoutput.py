# Databricks notebook source
####### generate the visit type cross walk table
corrected_loinc_xwalk = spark.sql(f"""
select *
-- add more columns above, all the nedss columns + mapped 
-- case when observationID not like '%-%' then corrected_code
case when observationID not in ('94500-6','94309-2','94558-4','94316-7','95209-3','94534-5','94559-2','94720-0','94533-7','95409-9','94565-9','94845-5','94531-1','94759-8','94502-2','94745-7','96119-3','95423-0') then corrected_code
else then observationID 
end as mapped_code 
from viewCVLabs cvlab
left join {databaseName}.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
""")