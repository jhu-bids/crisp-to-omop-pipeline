# Databricks notebook source
dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientVisits_output_masked_File')

# COMMAND ----------

## Read visit data
## some settings to set before reading parquet files
spark.sql("set spark.databricks.delta.autoCompact.enabled = true")
spark.sql("set spark.databricks.delta.autoOptimize.optimizeWrite=true")
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
spark.sql("SET spark.databricks.delta.overwriteSchema=true") 
spark.sql("set spark.databricks.delta.commitValidation.enabled=false")

#Read the contents of the visit parquet file into a dataframe
dfPatient = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/Patient_File')
dfEnc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientVisits_output_masked_File')
##display(dfPatient)
display(dfEnc)
dfEnc.count()
##dfPatient.count()
##5,523,842
##6,935,491 encounter

# COMMAND ----------

## prepare the dataframe
from datetime import datetime
from pyspark.sql.functions import col, when, lit, udf, to_date, to_timestamp
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.types import DateType

dfEnc = dfEnc.withColumn( "admitdt_date", to_date(dfEnc['admitdt'], 'MM/dd/yyyy'))
dfEnc = dfEnc.withColumn( "visit_start_date", to_date(dfEnc['admitdt'], 'MM/dd/yyyy'))
dfEnc = dfEnc.withColumn( "visit_start_datetime", to_timestamp(dfEnc['admitdt'], 'MM/dd/yyyy'))
dfEnc = dfEnc.withColumn( "visit_end_date", to_date(dfEnc['dischargedt'], 'MM/dd/yyyy'))
dfEnc = dfEnc.withColumn( "visit_end_datetime", to_timestamp(dfEnc['dischargedt'], 'MM/dd/yyyy'))


# COMMAND ----------

display(dfEnc)

# COMMAND ----------

dfPatient.createOrReplaceTempView('viewPatient')
dfEnc.createOrReplaceTempView('viewEncounter')

# COMMAND ----------

# MAGIC %sql
# MAGIC /***
# MAGIC 9202- outpatient visit
# MAGIC 9203- emergency room visit
# MAGIC 9201- inpatient stay
# MAGIC 581385 - Observation Room ********** should this be mapped to outpatient or observation room stay
# MAGIC ***/
# MAGIC select distinct 
# MAGIC /***is_ed_visit, ***/
# MAGIC PatientType, Data_Source, 
# MAGIC case when PatientType ='Outpatient' THEN 9202
# MAGIC   when PatientType ='Chronic patient' THEN 9202
# MAGIC   when PatientType ='Chronic patient with ED' THEN 9202
# MAGIC   when PatientType ='Outpatient with ED' THEN 9202
# MAGIC   when PatientType = 'Inpatient' THEN 9201
# MAGIC   when PatientType = 'Inpatient with ED' THEN 9201
# MAGIC   when PatientType = 'Observation' THEN 581385
# MAGIC   else 0
# MAGIC end as mapped_visit_concept_id,
# MAGIC case when PatientType ='Outpatient' THEN 'Outpatient Visit'
# MAGIC   when PatientType ='Chronic patient' THEN 'Outpatient Visit'
# MAGIC   when PatientType ='Chronic patient with ED' THEN 'Outpatient Visit'
# MAGIC   when PatientType ='Outpatient with ED' THEN 'Outpatient Visit'
# MAGIC   when PatientType = 'Inpatient' THEN 'Inpatient Visit'
# MAGIC   when PatientType = 'Inpatient with ED' THEN 'Inpatient Visit'
# MAGIC   when PatientType = 'Observation' THEN 'Observation Room'
# MAGIC   else 0
# MAGIC end as mapped_visit_concept_name
# MAGIC from viewEncounter

# COMMAND ----------

#### create the visit type crosswalk table 
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="visit_xwalk"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {dbname}.{tablename}( 
PatientType string, 
Data_Source string, 
mapped_visit_concept_id int,
mapped_visit_concept_name string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/crisp-covid/crisp_apr2021/visit_xwalk"
""")

# COMMAND ----------

####### generate the visit type cross walk table
dfvisit_xwalk = spark.sql("""
select distinct 
PatientType, Data_Source, 
case when PatientType ='Outpatient' THEN 9202
  when PatientType ='Chronic patient' THEN 9202
  when PatientType ='Chronic patient with ED' THEN 9202
  when PatientType ='Outpatient with ED' THEN 9202
  when PatientType = 'Inpatient' THEN 9201
  when PatientType = 'Inpatient with ED' THEN 9201
  when PatientType = 'Observation' THEN 581385
  else 0
end as mapped_visit_concept_id,
case when PatientType ='Outpatient' THEN 'Outpatient Visit'
  when PatientType ='Chronic patient' THEN 'Outpatient Visit'
  when PatientType ='Chronic patient with ED' THEN 'Outpatient Visit'
  when PatientType ='Outpatient with ED' THEN 'Outpatient Visit'
  when PatientType = 'Inpatient' THEN 'Inpatient Visit'
  when PatientType = 'Inpatient with ED' THEN 'Inpatient Visit'
  when PatientType = 'Observation' THEN 'Observation Room'
  else 0
end as mapped_visit_concept_name
from viewEncounter
""")

# COMMAND ----------

# Persist the visit cross walktable created from above 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# persist the data to the table for later access. 
dfvisit_xwalk.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/visit_xwalk")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.visit_xwalk 

# COMMAND ----------

# MAGIC %sql 
# MAGIC select distinct 
# MAGIC VisitsID_Reference_Key as visit_occurrence_id,
# MAGIC /***Research_Patient_Key as orig_person_id, ***/
# MAGIC p.person_id as person_id, 
# MAGIC xw.mapped_visit_concept_id as visit_concept_id,
# MAGIC   e.visit_start_date,
# MAGIC   e.visit_start_datetime, 
# MAGIC   e.visit_end_date,
# MAGIC   e.visit_end_datetime,
# MAGIC   32035 as visit_type_concept_id, /**** visit derived from EHR encounter record*****/
# MAGIC   0 as provider_id,
# MAGIC   c.care_site_id as care_site_id,
# MAGIC   e.PatientType as visit_source_value,
# MAGIC   mapped_visit_concept_id as visit_source_concept_id,
# MAGIC   0 as admitting_source_concept_id,
# MAGIC   e.Data_Source as admitting_source_value,
# MAGIC   0 as discharge_to_concept_id,
# MAGIC   null as discharge_to_source_value,
# MAGIC   0 as preceding_visit_occurrence_id
# MAGIC   from viewEncounter e
# MAGIC   join crisp_apr2021.visit_xwalk xw on e.PatientType = xw.PatientType 
# MAGIC   join crisp_apr2021.person p on e.Research_Patient_Key = p.person_id
# MAGIC   left join crisp_apr2021.care_site c on c.care_site_source_value = e.sourceid
# MAGIC   

# COMMAND ----------

## visit_occurrence data
dfvisit = spark.sql("""
select distinct 
VisitsID_Reference_Key as visit_occurrence_id,
p.person_id as person_id, 
xw.mapped_visit_concept_id as visit_concept_id,
  e.visit_start_date,
  e.visit_start_datetime, 
  e.visit_end_date,
  e.visit_end_datetime,
  32035 as visit_type_concept_id, /**** visit derived from EHR encounter record*****/
  0 as provider_id,
  c.care_site_id as care_site_id,
  e.PatientType as visit_source_value,
  mapped_visit_concept_id as visit_source_concept_id,
  0 as admitting_source_concept_id,
  e.Data_Source as admitting_source_value,
  0 as discharge_to_concept_id,
  null as discharge_to_source_value,
  0 as preceding_visit_occurrence_id
  from viewEncounter e
  join crisp_apr2021.visit_xwalk xw on e.PatientType = xw.PatientType 
  join crisp_apr2021.person p on e.Research_Patient_Key = p.person_id
  left join crisp_apr2021.care_site c on c.care_site_source_value = e.sourceid
  """)


# COMMAND ----------

#### create the visit type crosswalk table 
dbname= "crisp_apr2021"

path="crisp-covid/{}".format(dbname)
tablename="visit_occurrence"
spark.sql(f"""CREATE TABLE IF NOT EXISTS {dbname}.{tablename}( 
visit_occurrence_id	 int,
  person_id	int,
  visit_concept_id int,
  visit_start_date date,
  visit_start_datetime timestamp,
  visit_end_date date,
  visit_end_datetime timestamp,
  visit_type_concept_id	int,
  provider_id int,
  care_site_id int,
  visit_source_value string,
  visit_source_concept_id int,
  admitting_source_concept_id int,
  admitting_source_value string,
  discharge_to_concept_id int,
  discharge_to_source_value string,
  preceding_visit_occurrence_id	int
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/crisp-covid/crisp_apr2021/visit_occurrence"
""")

# COMMAND ----------

# Persist the visit occurrene data  
dfvisit.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/visit_occurrence")

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from crisp_apr2021.visit_occurrence

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct visit_occurrence_id) from crisp_apr2021.visit_occurrence
# MAGIC ---7,300,725 visit counts
# MAGIC ---6,935,489 distinct visit_occurrence_id
# MAGIC -- check dups in visit_occurrence_id with different care_site_id

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct visit_concept_id, mapped_visit_concept_name, count( distinct person_id)
# MAGIC from  crisp_apr2021.visit_occurrence v
# MAGIC left join  crisp_apr2021.visit_xwalk xw on xw.mapped_visit_concept_id = v.visit_concept_id
# MAGIC group by visit_concept_id, mapped_visit_concept_name

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct visit_occurrence_id ) from  crisp_apr2021.visit_occurrence 

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from  crisp_apr2021.visit_occurrence 

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct visit_concept_id, visit_source_value from  crisp_apr2021.visit_occurrence 

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct visit_concept_id,
# MAGIC case when visit_concept_id = 9201 then 'Inpatient'
# MAGIC when visit_concept_id = 9202 then 'Outpatient'
# MAGIC when visit_concept_id = 581385 then 'Observation'
# MAGIC end as mapped_visit_type_name, 
# MAGIC count(*) from  crisp_apr2021.visit_occurrence
# MAGIC group by visit_concept_id, mapped_visit_type_name

# COMMAND ----------

