-- Databricks notebook source
-- which database (schema): crisp_apr2021 crisp_sep2021
use crisp_sep2021;

-- COMMAND ----------

--4,349,706 -> 4,349,184
select format_number(count(distinct person_id),0) as total_cohort
from person;

-- COMMAND ----------

-- break down by gender: 8532 - F
select c.concept_name as gender, count(distinct person_id) as cnt 
from person p left join omop_vocab_20210727.concept c on p.gender_concept_id = c.concept_id
group by 1
order by count(distinct person_id) desc;

-- COMMAND ----------

-- how about race
select c.concept_name as race, count(distinct person_id) as cnt 
from person p left join omop_vocab_20210727.concept c on p.race_concept_id = c.concept_id
group by 1
order by count(distinct person_id) desc;

-- COMMAND ----------

-- ethnicity
select
  c.concept_name as ethnicity,
  count(distinct person_id) as cnt
from
  person p
  left join omop_vocab_20210727.concept c on p.ethnicity_concept_id = c.concept_id
group by
  1
order by
  count(distinct person_id) desc;

-- COMMAND ----------

--year_of_birth
select year_of_birth as year_birth, count(distinct person_id) as cnt 
from person 
where year_of_birth < year(current_date()) and year_of_birth > 1900
group by 1
order by 1;

-- COMMAND ----------

select format_number(count(distinct person_id),0) as total_death
from death
where person_id in (select person_id from person);

-- COMMAND ----------

select year_of_birth as year_birth, count(distinct person_id) as cnt 
from person 
where year_of_birth < year(current_date()) and year_of_birth > 1900 and person_id in (select person_id from death)
group by 1
order by 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ##table completeness (27/27 pass)

-- COMMAND ----------

/*********
MEASURE_VALUE_COMPLETENESS
Computing number of null values and the proportion to total records per field

Parameters used in this template:
cdmDatabaseSchema = N3C_OMOP531_Instance
cdmTableName = PERSON
cdmFieldName = birth_datetime, provider_id,gender_source_concept_id,person_id
**********/


SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
	FROM (SELECT 'PERSON.birth_datetime' AS violating_field, cdmTable.* 
		FROM PERSON cdmTable
		  WHERE cdmTable.birth_datetime IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM PERSON
 ) denominator
 ;


-- COMMAND ----------

SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
	FROM (SELECT 'PERSON.provider_id' AS violating_field, cdmTable.* 
		FROM PERSON cdmTable
		  WHERE cdmTable.provider_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM PERSON
 ) denominator
 ;

-- COMMAND ----------

SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
	FROM (SELECT 'PERSON.gender_source_concept_id' AS violating_field, cdmTable.* 
		FROM PERSON cdmTable
		  WHERE cdmTable.gender_source_concept_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM PERSON
 ) denominator
 ;

-- COMMAND ----------

 SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
	FROM (SELECT 'PERSON.person_id' AS violating_field, cdmTable.* 
		FROM PERSON cdmTable
		  WHERE cdmTable.person_id IS NULL
	 ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM PERSON
 ) denominator
 ;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ##table Conformance (27/31 pass)

-- COMMAND ----------

/* fail 1
The number and percent of records that have a value in the CARE_SITE_ID field in the PERSON table that does not exist in the CARE_SITE table. (Threshold=0%).
reson: care_site_id all 0 in person table
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PERSON.CARE_SITE_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.person cdmtable
 
 left join crisp_sep2021.care_site fktable
 on cdmtable.care_site_id = fktable.care_site_id
 where fktable.care_site_id is null and cdmtable.care_site_id is not null 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.person cdmtable
 
) denominator;

-- COMMAND ----------

/* fail 2
The number and percent of records that have a duplicate value in the PERSON_ID field of the PERSON. (Threshold=0%).
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PERSON.PERSON_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.person cdmtable
 
 where cdmtable.person_id in ( select person_id 
 from crisp_sep2021.person
 group by person_id
 having COUNT(*) > 1 ) 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.person cdmtable
 
) denominator;

-- COMMAND ----------

/* fail 0
The number and percent of records that have a value in the GENDER_CONCEPT_ID field in the PERSON table that does not exist in the CONCEPT table. (Threshold=0%).
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PERSON.GENDER_CONCEPT_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.person cdmtable
 
 left join omop_vocab_20210727.concept fktable
 on cdmtable.gender_concept_id = fktable.concept_id
 where fktable.concept_id is null and cdmtable.gender_concept_id is not null 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.person cdmtable
 
) denominator;

-- COMMAND ----------

/* fail 3
The number and percent of records that have a value in the PROVIDER_ID field in the PERSON table that does not exist in the PROVIDER table. (Threshold=0%).
reson: we do not have provider table
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PERSON.PROVIDER_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.person cdmtable
 
 left join crisp_sep2021.provider fktable
 on cdmtable.provider_id = fktable.provider_id
 where fktable.provider_id is null and cdmtable.provider_id is not null 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.person cdmtable
 
) denominator;

-- COMMAND ----------

/* fail 4 (5.86%)
The number and percent of records that have a value in the RACE_CONCEPT_ID field in the PERSON table that do not conform to the RACE domain. (Threshold=0%).
*/
SELECT num_violated_rows, case when denominator.num_rows = 0 then 0 else 1.0*num_violated_rows/denominator.num_rows end as pct_violated_rows, 
 denominator.num_rows as num_denominator_rows
 FROM (select COUNT(violated_rows.violating_field) as num_violated_rows
 from
 (
 select 'PERSON.RACE_CONCEPT_ID' as violating_field, cdmtable.* 
 from crisp_sep2021.person cdmtable
 left join crisp_sep2021.concept co
 on cdmtable.race_concept_id = co.concept_id
 
 where co.concept_id != 0 and co.domain_id != 'Race'
 
 ) violated_rows
) violated_row_count cross join (select COUNT(*) as num_rows
 from crisp_sep2021.person cdmtable
 
) denominator;

-- COMMAND ----------

/*********
FIELD_IS_STANDARD_VALID_CONCEPT

all standard concept id fields are standard and valid

Parameters used in this template:
cdmDatabaseSchema = N3C_OMOP531_Instance
vocabDatabaseSchema = N3C_OMOP531_Instance
cdmTableName = PERSON
cdmFieldName = gender_concept_id,race_concept_id,ethnicity_concept_id
**********/

SELECT num_violated_rows, CASE WHEN denominator.num_rows = 0 THEN 0 ELSE 1.0*num_violated_rows/denominator.num_rows END  AS pct_violated_rows, 
  denominator.num_rows as num_denominator_rows
FROM (SELECT COUNT(violated_rows.violating_field) AS num_violated_rows
	FROM (SELECT 'PERSON.gender_concept_id' AS violating_field, cdmTable.* 
		  FROM PERSON cdmTable
		  join omop_vocab_20210727.concept co ON cdmTable.gender_concept_id = co.concept_id
		    WHERE co.concept_id != 0 AND (co.standard_concept != 'S' OR co.invalid_reason IS NOT NULL ) 
   ) violated_rows
 ) violated_row_count,
(SELECT COUNT(*) AS num_rows
	FROM PERSON
 ) denominator
 ;

-- COMMAND ----------

select * from person limit 10;

-- COMMAND ----------

select * from death limit 10;

-- COMMAND ----------

-- death table
select death_type_concept_id,cause_concept_id,cause_source_value,format_number(count(person_id),0) as total_death from death
group by death_type_concept_id,cause_concept_id,cause_source_value;

-- COMMAND ----------

select format_number(count(person_id),0) as total_death from death
where person_id in (select person_id from person);

-- COMMAND ----------

