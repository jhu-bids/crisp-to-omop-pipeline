-- Databricks notebook source
-- which database (schema)
use crisp_sep2021;

-- COMMAND ----------

select * from visit_occurrence limit 10;

-- COMMAND ----------

describe table visit_occurrence

-- COMMAND ----------

--need to figure out why it's only about half??? same result as cell below
select format_number(count(visit_occurrence_id),0) as total_visit,format_number(count(distinct person_id),0) as total_person
from visit_occurrence;

-- COMMAND ----------

/*********
The number and percent of persons in the CDM that do not have at least one record in the VISIT_OCCURRENCE table (Threshold=95%).
Table Level:  
MEASURE_PERSON_COMPLETENESS
Determine what #/% of persons have at least one record in the cdmTable

Parameters used in this template:
cdmDatabaseSchema = N3C_OMOP531_Instance
cdmTableName = VISIT_OCCURRENCE

**********/
SELECT
  format_number(num_violated_rows, 0),
  CASE
    WHEN denominator.num_rows = 0 THEN 0
    ELSE 1.0 * num_violated_rows / denominator.num_rows
  END AS pct_violated_rows,
  format_number(denominator.num_rows, 0) as num_denominator_rows
FROM
  (
    SELECT
      COUNT(violated_rows.person_id) AS num_violated_rows
    FROM
      (
        SELECT
          cdmTable.*
        FROM
          person cdmTable
          LEFT JOIN VISIT_OCCURRENCE cdmTable2 ON cdmTable.person_id = cdmTable2.person_id
        WHERE
          cdmTable2.person_id IS NULL
      ) violated_rows
  ) violated_row_count,
  (
    SELECT
      COUNT(*) AS num_rows
    FROM
      person
  ) denominator;

-- COMMAND ----------

/* conformance: fail 1
The number and percent of records that have a value in the PRECEDING_VISIT_OCCURRENCE_ID field in the VISIT_OCCURRENCE table that does not exist in the VISIT_OCCURRENCE table. (Threshold=0%).
reson: we all map to 0
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'VISIT_OCCURRENCE.PRECEDING_VISIT_OCCURRENCE_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.visit_occurrence cdmtable
 
 left join crisp_sep2021.visit_occurrence fktable
 on cdmtable.preceding_visit_occurrence_id = fktable.visit_occurrence_id
 where fktable.visit_occurrence_id is null and cdmtable.preceding_visit_occurrence_id is not null 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.visit_occurrence cdmtable
 
) denominator;

-- COMMAND ----------

/* fail 2
The number and percent of records that have a duplicate value in the VISIT_OCCURRENCE_ID field of the VISIT_OCCURRENCE. (Threshold=0%).
about 10% why??
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'VISIT_OCCURRENCE.VISIT_OCCURRENCE_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.visit_occurrence cdmtable
 
 where cdmtable.visit_occurrence_id in ( select visit_occurrence_id 
 from crisp_sep2021.visit_occurrence
 group by visit_occurrence_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.visit_occurrence cdmtable
 
) denominator;

-- COMMAND ----------

/* fail 3
The number and percent of records that have a value in the PROVIDER_ID field in the VISIT_OCCURRENCE table that does not exist in the PROVIDER table. (Threshold=0%).
reson: we don't have provider table
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'VISIT_OCCURRENCE.PROVIDER_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.visit_occurrence cdmtable
 
 left join crisp_sep2021.provider fktable
 on cdmtable.provider_id = fktable.provider_id
 where fktable.provider_id is null and cdmtable.provider_id is not null 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.visit_occurrence cdmtable
 
) denominator;

-- COMMAND ----------

-- what kind of visit (visit_concept_id)
select c.concept_name as visit,count(visit_occurrence_id) as number_visit
from visit_occurrence v left join omop_vocab_20210727.concept c on v.visit_concept_id = c.concept_id
group by 1
order by count(visit_occurrence_id) desc;

-- COMMAND ----------

-- remapped visit types (visit_type_concept_id) (they are in visit_xwalk)
select c.concept_name as visit,format_number(count(visit_occurrence_id),0) as number_visit
from visit_occurrence v left join omop_vocab_20210727.concept c on v.visit_type_concept_id = c.concept_id
group by 1;

-- COMMAND ----------

-- care_site (pass)
select c.care_site_name as care_site,v.visit_source_value, format_number(count(visit_occurrence_id),0) as number_visit
from visit_occurrence v left join care_site c on v.care_site_id = c.care_site_id
group by 1,2
order by count(visit_occurrence_id) desc;

-- COMMAND ----------

-- location: fail - what does this mean?
-- The number and percent of records that have a duplicate value in the LOCATION_ID field of the LOCATION. (Threshold=0%).
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'LOCATION.LOCATION_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.location cdmtable
 
 where cdmtable.location_id in ( select location_id 
 from crisp_sep2021.location
 group by location_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.location cdmtable
 
) denominator;

-- COMMAND ----------

select format_number(count(distinct location_id),0) as total_id, format_number(count(*),0) as toal_record from location;

-- COMMAND ----------

/* Condition_occurrenct conformance fail 1
The number and percent of records that have a duplicate value in the CONDITION_OCCURRENCE_ID field of the CONDITION_OCCURRENCE. (Threshold=0%).
fail 2
The number and percent of records that have a value in the PROVIDER_ID field in the CONDITION_OCCURRENCE table that does not exist in the PROVIDER table. (Threshold=0%).
reson: no provider table
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'CONDITION_OCCURRENCE.CONDITION_OCCURRENCE_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.condition_occurrence cdmtable
 
 where cdmtable.condition_occurrence_id in ( select condition_occurrence_id 
 from crisp_sep2021.condition_occurrence
 group by condition_occurrence_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.condition_occurrence cdmtable
 
) denominator;

-- COMMAND ----------

-- drug_exposure: fail 3 - no provider, no end_date (2)
select * from drug_exposure limit 20;

-- COMMAND ----------

select c.concept_name as drug, count(*) from drug_exposure d left join concept c on d.drug_concept_id = c.concept_id
group by c.concept_name
order by count(*) desc;

-- COMMAND ----------

-- measurement (100% not from person, maping wrong?? reason: no record yet)
select * from measurement limit 20;

-- COMMAND ----------

-- OBSERVATION: fail 1/3, and fail 3 is no provider
-- The number and percent of records with a value of 0 in the standard concept field UNIT_CONCEPT_ID in the OBSERVATION table. (Threshold=5%).
-- reson: unit_concept_id mapped to 0
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'OBSERVATION.UNIT_CONCEPT_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.observation cdmtable
 
 where cdmtable.unit_concept_id = 0 and cdmtable.value_as_number is not null
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.observation cdmtable
 
 where cdmtable.value_as_number is not null
) denominator;

-- COMMAND ----------

/* fail 2: not too bad, less than 2% (1.89%)
The number and percent of records that have a duplicate value in the OBSERVATION_ID field of the OBSERVATION. (Threshold=0%).
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'OBSERVATION.OBSERVATION_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.observation cdmtable
 
 where cdmtable.observation_id in ( select observation_id 
 from crisp_sep2021.observation
 group by observation_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.observation cdmtable
 
) denominator;

-- COMMAND ----------

/* procedure_occurrence fail 1 completeness (0.02%)
The number and percent of records with a NULL value in the PROCEDURE_DATE of the PROCEDURE_OCCURRENCE. (Threshold=0%).
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PROCEDURE_OCCURRENCE.PROCEDURE_DATE' as violating_field, cdmtable.* 
 from crisp_sep2021.procedure_occurrence cdmtable
 
 where cdmtable.procedure_date is null
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.procedure_occurrence cdmtable
 
) denominator;

-- COMMAND ----------

-- fail 2 conformance (well, no provider table)
-- The number and percent of records that have a value in the PROVIDER_ID field in the PROCEDURE_OCCURRENCE table that does not exist in the PROVIDER table. (Threshold=0%).
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PROCEDURE_OCCURRENCE.PROVIDER_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.procedure_occurrence cdmtable
 
 left join crisp_sep2021.provider fktable
 on cdmtable.provider_id = fktable.provider_id
 where fktable.provider_id is null and cdmtable.provider_id is not null 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.procedure_occurrence cdmtable
 
) denominator;