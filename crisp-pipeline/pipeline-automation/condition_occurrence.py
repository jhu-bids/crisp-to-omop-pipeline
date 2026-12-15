# Databricks notebook source
##dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/')
dbutils.fs.ls('/mnt/crisp-covid/sftp/')
dbutils.widgets.removeAll()
dbutils.widgets.text("parquetFilePath", "/mnt/crisp-covid/sftp/JHU_Full_Load_09_08_2022_Parquet/", "CRISP parquet file path")
dbutils.widgets.text("databaseName", "crisp_08sept2022", "CRISP database name")
dbutils.widgets.text("omop vocabulary files", "omop_vocab", "OMOP vocabulary database name")
dbutils.widgets.text("previousDatabaseName", "crisp_sep2022", "Previous Database name")
path=dbutils.widgets.get("parquetFilePath")
databaseName=dbutils.widgets.get("databaseName")
dbname=databaseName
previousDatabaseName=dbutils.widgets.get("previousDatabaseName")

# COMMAND ----------

### process condition from diagnosis/procedures/labs/covid labs
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

#set file path for the following set of parquet files
path=dbutils.widgets.get("parquetFilePath")

patientFile = path+'Patient_File'
encFile = path+'PatientVisits_output_File'
genderFile = path+'Missing_gender_File'
diagnosisFile = path+'PatientDiagnosisVisits_output_File'
procFile = path+'PatientProcedureVisits_output_File'
labFile = path+'All_Lab_observations_output_File'
cvLabFile = path+'NEDSS_Test_Output_File'
cvLabUndupFile = path+'NEDSS_Test_Output_unduplicated_File'
vaccFile = path+'Covid19_Vaccinations_File'
visitFile= path+'PatientVisits_output_File'

dfPatient = spark.read.parquet(patientFile)
dfDiagnosis = spark.read.parquet(diagnosisFile)
dfProc = spark.read.parquet(procFile)
dfLabs = spark.read.parquet(labFile)
dfCVLabs = spark.read.parquet(cvLabFile)
dfVacc = spark.read.parquet(vaccFile)


# dfDiagnosis = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_06_03_2021_Parquet/PatientDiagnosisVisits_output_File')
# dfProc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_06_03_2021_Parquet/PatientProcedureVisits_output_File')
# dfLabs = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_06_03_2021_Parquet/All_Lab_observations_output_File')
# dfCVLabs = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_06_03_2021_Parquet/NEDSS_Test_Output_File')
# dfVacc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/covid19_vaccinationss_File')

dfPatient = dfPatient.dropDuplicates()

dfDiagnosis = dfDiagnosis.dropDuplicates()
##
dfProc = dfProc.dropDuplicates()
##
dfLabs = dfLabs.dropDuplicates()
##
dfCVLabs = dfCVLabs.dropDuplicates()
##
dfVacc = dfVacc.dropDuplicates()
##5,285,011

# COMMAND ----------

from pyspark.sql.functions import col, when, lit, udf, to_date, to_timestamp
from pyspark.sql.functions import length
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.functions import sha2, concat_ws
from datetime import datetime
from pyspark.sql import types as T
from pyspark.sql.types import DateType

dfDiagnosis = dfDiagnosis.withColumn("dx_code", F.concat(dfDiagnosis.Diagnosis.substr(1,3), lit('.'), dfDiagnosis.Diagnosis.substr(4, 10)))
dfDiagnosis = dfDiagnosis.withColumn("mapped_vocabulary_id", lit("ICD10CM"))
dfProc = dfProc.withColumn("mapped_vocabulary_id", lit("ICD10PCS"))

dfVisit = dfVisit.withColumn( "admitdt_date", to_date(dfVisit['admitdt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_start_date", to_date(dfVisit['admitdt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_start_datetime", to_timestamp(dfVisit['admitdt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_end_date", to_date(dfVisit['dischargedt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_end_datetime", to_timestamp(dfVisit['dischargedt'], 'MM/dd/yyyy'))


dfDiagnosis = dfDiagnosis.withColumn("diag_id", F.concat_ws("-", "Research_Patient_Key", "VisitsID_Reference_Key", "Sequence", "Diagnosis", "data_source"))
dfDiagnosis.distinct()

# COMMAND ----------

dfDiagnosis.distinct()
display(dfDiagnosis)

# COMMAND ----------

dfDiagnosis = dfDiagnosis.drop_duplicates()
dfDiagnosis.count()


# COMMAND ----------

display(dfDiagnosis)

# COMMAND ----------

### create view of the dataframe
# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

tbl_name = "viewPatient"
dfPatient.createOrReplaceTempView(tbl_name)

tblName = "viewEnc"
dfVisit.createOrReplaceTempView(tblName)

diag_tbl_name = "viewDiag"
dfDiagnosis.createOrReplaceTempView(diag_tbl_name) 

proc_tbl_name = "viewProc"
dfProc.createOrReplaceTempView(proc_tbl_name) 

lab_tbl_name = "viewLabs"
dfLabs.createOrReplaceTempView(lab_tbl_name) 

cvlab_tbl_name = "viewCVLabs"
dfCVLabs.createOrReplaceTempView(cvlab_tbl_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select diag_id, Research_Patient_Key, VisitsID_Reference_Key, Sequence, Diagnosis, data_source, dx_code
# MAGIC --count(*) cnt
# MAGIC from viewDiag 
# MAGIC --group by diag_id, Research_Patient_Key, VisitsID_Reference_Key, Sequence, Diagnosis, data_source, dx_code
# MAGIC where Research_Patient_Key in (31523419) and VisitsID_Reference_Key in ( 90000229)
# MAGIC --having count(*) >1
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select  
# MAGIC    diag_id, 
# MAGIC    md5(diag_id) as hashed_id, 
# MAGIC    cast(conv(substr(md5(diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as diagnosis_id, 
# MAGIC    sequence,
# MAGIC    0 as pk_collison_bit
# MAGIC    from viewDiag d

# COMMAND ----------

### persist the visit_occurrence data
### diag_id = 30487155-90000024-1-J189-Inpatient Visit Diagnosis/hashed_id= c2788efb390845b04fc6d5757a004723/condition_occurrence_id = 2120887928128603
dfCondition_key_lookup = spark.sql("""
select  
   diag_id, 
   md5(diag_id) as hashed_id, 
   cast(conv(substr(md5(diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as condition_occurrence_id, 
   sequence,
   0 as pk_collison_bit
   from viewDiag d
""")

# COMMAND ----------

##dbname= "crisp_apr2021"
##path="crisp-covid/{}".format(dbname)
path="crisp-covid/warehouse/"+databaseName

# COMMAND ----------

#### create the condition_key_lookup table to check for pk collision
#   diag_id string,
#   hashed_id	string,
#   condition_occurrence_id long,
#   pk_collision_bit int
tablename="condition_key_lookup"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  diag_id string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

# Persist the condition key lookup table
# persist the data to the table for later access. 
dfCondition_key_lookup.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"{databaseName}.{tablename}")

# COMMAND ----------

# MAGIC %sql
# MAGIC select *
# MAGIC from ${databaseName}.condition_key_lookup 
# MAGIC  
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(condition_occurrence_id) from 
# MAGIC from crisp_apr2021.condition_key_lookup 
# MAGIC --76,127,348
# MAGIC --48,269,204 after dedup

# COMMAND ----------

# MAGIC %sql
# MAGIC   select 
# MAGIC   cast(conv(substr(md5(diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as condition_occurrence_id,
# MAGIC   p.person_id,
# MAGIC   target_concept_id AS condition_concept_id,
# MAGIC   visit_start_date as condition_start_date,
# MAGIC   visit_start_datetime as condition_start_datetime,
# MAGIC   visit_end_date as condition_end_date,
# MAGIC   visit_end_datetime as condition_end_datetime,
# MAGIC   32817 as condition_type_concept_id,
# MAGIC   cast(null as string) as stop_reason,
# MAGIC   cast(0 as int) as provider_id,
# MAGIC   visit_occurrence_id,
# MAGIC   0 as visit_detail_id,
# MAGIC   concat( d.dx_code, '|', xw.source_code_description) as condition_source_value,
# MAGIC   xw.source_concept_id as condition_source_concept_id,
# MAGIC   cast(null as string) as condition_status_source_value,
# MAGIC   0 as condition_status_concept_id
# MAGIC   from viewDiag d
# MAGIC   join  crisp_apr2021.person p on d.Research_Patient_Key = p.person_id
# MAGIC   join  crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = d.VisitsID_Reference_Key and v.person_id = d.Research_Patient_Key
# MAGIC   left join crisp_apr2021.c2o_code_xwalk xw on d.dx_code = xw.src_code and d.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   where xw.target_domain_id ='Condition'
# MAGIC

# COMMAND ----------

### 1. create table, 2 create df with source data 3. persist data
### create condition_occurrence table 
##dbname= "crisp_apr2021"
##path="crisp-covid/{}".format(dbname)

tablename="condition_occurrence"
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  condition_occurrence_id bigint,
  person_id int,
  condition_concept_id int,
  condition_start_date date,
  condition_start_datetime timestamp,
  condition_end_date date,
  condition_end_datetime timestamp,
  condition_type_concept_id int,
  stop_reason string,
  provider_id int,
  visit_occurrence_id int,
  visit_detail_id int,
  condition_source_value string,
  condition_source_concept_id int,
  condition_status_source_value string,
  condition_status_concept_id int
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

# persist the visit_occurrence data
### diag_id = 30487155-90000024-1-J189-Inpatient Visit Diagnosis/hashed_id= c2788efb390845b04fc6d5757a004723/condition_occurrence_id = 2120887928128603
dfCondition = spark.sql("""
  select 
  cast(conv(substr(md5(diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as condition_occurrence_id,
  p.person_id,
  target_concept_id AS condition_concept_id,
  visit_start_date as condition_start_date,
  visit_start_datetime as condition_start_datetime,
  visit_end_date as condition_end_date,
  visit_end_datetime as condition_end_datetime,
  32817 as condition_type_concept_id,
  cast(null as string) as stop_reason,
  cast(0 as int) as provider_id,
  visit_occurrence_id,
  0 as visit_detail_id,
  xw.source_code_description as condition_source_value,
  xw.source_concept_id as condition_source_concept_id,
  cast(null as string) as condition_status_source_value,
  0 as condition_status_concept_id
  from viewDiag d
  join  crisp_apr2021.person p on d.Research_Patient_Key = p.person_id
  join  crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = d.VisitsID_Reference_Key and v.person_id = d.Research_Patient_Key
  left join crisp_apr2021.c2o_code_xwalk xw on d.dx_code = xw.src_code and d.mapped_vocabulary_id = xw.src_vocab_code
  where xw.target_domain_id ='Condition'

""")

# COMMAND ----------

dfCondition= dfCondition.drop_duplicates()

# COMMAND ----------

### persist condition dataset
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# persist the data to the table for later access. 
(dfCondition.selectExpr("*","current_timestamp() as run_timeStamp")
.write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/condition_occurrence"))


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.condition_occurrence

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_apr2021.condition_occurrence
# MAGIC --60,156,651
# MAGIC --36,024,760  after dedup
# MAGIC --36,024,760

# COMMAND ----------

# MAGIC %sql
# MAGIC /**** some of the diagnosis data goes to the observaton */
# MAGIC select distinct cdm_tbl,target_domain_id, count(*) cnt from crisp_apr2021.c2o_code_xwalk xw 
# MAGIC /***where target_domain_id ='Observation'***/
# MAGIC group by cdm_tbl,target_domain_id

# COMMAND ----------

# MAGIC  %sql 
# MAGIC  --- observation data, create df with obs data/ create table/ persist data
# MAGIC   select 
# MAGIC   cast(conv(substr(md5(diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as observation_id,
# MAGIC   p.person_id,
# MAGIC   xw.target_concept_id as observation_concept_id,
# MAGIC   v.visit_start_date as observation_date,
# MAGIC   v.visit_start_datetime as observation_datetime,
# MAGIC   32817 as observation_type_concept_id,
# MAGIC   0 as value_as_number,
# MAGIC   null as value_as_string,
# MAGIC   xw.target_concept_id as value_as_concept_id,
# MAGIC   0 as qualifier_concept_id,
# MAGIC   0 as unit_concept_id,
# MAGIC   0 as provider_id,
# MAGIC   v.visit_occurrence_id,
# MAGIC   cast(0 as int) as visit_detail_id,
# MAGIC   xw.source_code_description as observation_source_value,
# MAGIC   xw.source_concept_id as observation_source_concept_id,
# MAGIC   cast(null as string) as unit_source_value,
# MAGIC   cast(null as string) as qualifier_source_value
# MAGIC   from viewDiag d
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on d.dx_code = xw.src_code and d.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   join crisp_apr2021.person p on d.Research_Patient_Key = p.person_id
# MAGIC   join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = d.VisitsID_Reference_Key and v.person_id = d.Research_Patient_Key
# MAGIC   where xw.target_domain_id ='Observation'

# COMMAND ----------

### persist condition dataset
 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

dfObservation = spark.sql("""
select distinct 
  cast(conv(substr(md5(diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as observation_id,
  p.person_id,
  xw.target_concept_id as observation_concept_id,
  v.visit_start_date as observation_date,
  v.visit_start_datetime as observation_datetime,
  32817 as observation_type_concept_id,
  0 as value_as_number,
  null as value_as_string,
  xw.source_concept_id as value_as_concept_id,
  0 as qualifier_concept_id,
  0 as unit_concept_id,
  0 as provider_id,
  v.visit_occurrence_id,
  cast(0 as int) as visit_detail_id,
  xw.source_code_description as observation_source_value,
  xw.source_concept_id as observation_source_concept_id,
  cast(null as string) as unit_source_value,
  cast(null as string) as qualifier_source_value
  from viewDiag d
  join crisp_apr2021.c2o_code_xwalk xw on d.dx_code = xw.src_code and d.mapped_vocabulary_id = xw.src_vocab_code
  join crisp_apr2021.person p on d.Research_Patient_Key = p.person_id
  join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = d.VisitsID_Reference_Key and v.person_id = d.Research_Patient_Key
  where xw.target_domain_id ='Observation'
  """)

# COMMAND ----------

### create the observation table 
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="observation"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  observation_id long,
  person_id	int,
  observation_concept_id int,
  observation_date date,
  observation_datetime timestamp,
  observation_type_concept_id int,
  value_as_number int,
  value_as_string string,
  value_as_concept_id int,
  qualifier_concept_id int,
  unit_concept_id int,
  provider_id int,
  visit_occurrence_id int,
  visit_detail_id int,
  observation_source_value string,
  observation_source_concept_id	int,
  unit_source_value	string,
  qualifier_source_value string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

### persist condition dataset
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# persist the data to the table for later access. 
dfObservation.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/observation")


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.observation

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct observation_id) from crisp_apr2021.observation
# MAGIC --count 5,537,668
# MAGIC -- distinct observation_id 10,395,914
# MAGIC --12,533,689

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_apr2021.observation
# MAGIC ---10,484,212
# MAGIC -- 12,649,727
# MAGIC --12,649,727
# MAGIC  

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(condition_occurrence_id), count(*) cnt
# MAGIC FROM crisp_apr2021.condition_key_lookup
# MAGIC GROUP BY condition_occurrence_id
# MAGIC --ORDER BY COUNT(condition_occurrence_id) DESC
# MAGIC having count(condition_occurrence_id) > 1
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select condition_occurrence_id, count(*) cnt
# MAGIC from crisp_apr2021.condition_occurrence
# MAGIC group by condition_occurrence_id
# MAGIC having cnt > 1

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.condition_occurrence 
# MAGIC where condition_occurrence_id in (1941400946170166, 436593303359984)

# COMMAND ----------

