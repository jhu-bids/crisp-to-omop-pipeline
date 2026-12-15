# Databricks notebook source
### procedures
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

dfPatient = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/Patient_File')
dfVisit = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientVisits_output_masked_File')
dfDiagnosis = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientDiagnosisVisits_output_masked_File')
dfProc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientProcedureVisits_output_masked_File')
dfLabs = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/All_Lab_observations_File')
dfCVLabs = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/NEDSS_Test_Output_File')
dfVacc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/covid19_vaccinationss_File')

dfPatient.count()

dfDiagnosis.count()
##
dfProc.count()
##
dfLabs.count()
##
dfCVLabs.count()
##
dfVacc.count()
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
from pyspark.sql.types import StringType
from pyspark.sql.functions import date_format

dfDiagnosis = dfDiagnosis.withColumn("dx_code", F.concat(dfDiagnosis.Diagnosis.substr(1,3), lit('.'), dfDiagnosis.Diagnosis.substr(4, 10)))
dfDiagnosis = dfDiagnosis.withColumn("mapped_vocabulary_id", lit("ICD10CM"))
dfDiagnosis = dfDiagnosis.withColumn("diag_id", F.concat_ws("-", "Research_Patient_Key", "VisitsID_Reference_Key", "Sequence", "Diagnosis", "data_source"))

dfProc = dfProc.withColumn("mapped_vocabulary_id", lit("ICD10PCS"))
dfProc = dfProc.withColumn("proc_id", F.concat_ws("-", "Research_Patient_Key", "VisitsID_Reference_Key", "Sequence", "procedureType", "proceduredate", "data_source"))
dfProc = dfProc.withColumn("proc_date", to_date(dfProc['proceduredate'], 'MM/dd/yyyy'))
dfProc = dfProc.withColumn("proc_datetime", to_timestamp(dfProc['proceduredate'], 'MM/dd/yyyy'))

###proceduredate


# COMMAND ----------

display(dfProc)


# COMMAND ----------

### create view of the dataframe
# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
tbl_name = "viewPatient"
dfPatient.createOrReplaceTempView(tbl_name)

tblName = "viewVisit"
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
# MAGIC Select * from viewProc

# COMMAND ----------

# MAGIC %sql
# MAGIC /**** procedure data to procedure domain ***/
# MAGIC select distinct 
# MAGIC   pr.proc_id as proc_id,
# MAGIC   md5(pr.proc_id) as hashed_id, 
# MAGIC   cast(conv(substr(md5(pr.proc_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as procedure_occurrence_id,
# MAGIC   p.person_id,
# MAGIC   xw.target_concept_id as procedure_concept_id,
# MAGIC   pr.proc_date as procedure_date,
# MAGIC   pr.proc_datetime as procedure_datetime,
# MAGIC   32817 as procedure_type_concept_id,
# MAGIC    CAST(null as int) as modifier_concept_id,
# MAGIC   CAST(null as int) quantity,
# MAGIC   CAST(null as int) AS provider_id,
# MAGIC   v.visit_occurrence_id as visit_occurrence_id,
# MAGIC   cast(null as int) visit_detail_id,
# MAGIC   pr.procedureType as procedure_source_value,
# MAGIC   xw.source_concept_id as procedure_source_concept_id,
# MAGIC   CAST(null as string) modifier_source_value,
# MAGIC   xw.target_concept_name
# MAGIC   from viewProc pr
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on pr.procedureType = xw.src_code and pr.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   join crisp_apr2021.person p on pr.Research_Patient_Key = p.person_id
# MAGIC   join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = pr.VisitsID_Reference_Key and v.person_id = pr.Research_Patient_Key
# MAGIC   where xw.target_domain_id ='Procedure' and xw.src_vocab_code = pr.mapped_vocabulary_id and VisitsID_Reference_Key is not null and pr.procedureType is not null 
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC --get diagnosis data and procedure source data and insert to procedure domain
# MAGIC select distinct 
# MAGIC   pr.proc_id as proc_id,
# MAGIC   md5(pr.proc_id) as hashed_id, 
# MAGIC   cast(conv(substr(md5(pr.proc_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as procedure_occurrence_id,
# MAGIC   p.person_id,
# MAGIC   xw.target_concept_id as procedure_concept_id,
# MAGIC   pr.proc_date as procedure_date,
# MAGIC   pr.proc_datetime as procedure_datetime,
# MAGIC   32817 as procedure_type_concept_id,
# MAGIC    CAST(null as int) as modifier_concept_id,
# MAGIC   CAST(null as int) quantity,
# MAGIC   CAST(null as int) AS provider_id,
# MAGIC   v.visit_occurrence_id as visit_occurrence_id,
# MAGIC   cast(null as int) visit_detail_id,
# MAGIC   pr.procedureType as procedure_source_value,
# MAGIC   xw.source_concept_id as procedure_source_concept_id,
# MAGIC   CAST(null as string) modifier_source_value,
# MAGIC   xw.target_concept_name
# MAGIC   from viewProc pr
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on pr.procedureType = xw.src_code and pr.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   join crisp_apr2021.person p on pr.Research_Patient_Key = p.person_id
# MAGIC   join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = pr.VisitsID_Reference_Key and v.person_id = pr.Research_Patient_Key
# MAGIC   where xw.target_domain_id ='Procedure' and xw.src_vocab_code = pr.mapped_vocabulary_id and VisitsID_Reference_Key is not null and pr.procedureType is not null 
# MAGIC union
# MAGIC select distinct
# MAGIC   d.diag_id as proc_id,
# MAGIC   md5(d.diag_id) as hashed_id, 
# MAGIC   cast(conv(substr(md5(d.diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as procedure_occurrence_id,
# MAGIC   p.person_id,
# MAGIC   xw.target_concept_id as procedure_concept_id,
# MAGIC   v.visit_start_date as procedure_date,
# MAGIC   v.visit_start_datetime as procedure_datetime,
# MAGIC   32817 as procedure_type_concept_id,
# MAGIC   CAST(null as int) as modifier_concept_id,
# MAGIC   CAST(null as int) quantity,
# MAGIC   CAST(null as int) AS provider_id,
# MAGIC   v.visit_occurrence_id as visit_occurrence_id,
# MAGIC   cast(null as int) visit_detail_id,
# MAGIC   concat( d.dx_code, '|', xw.source_code_description) as procedure_source_value,
# MAGIC   xw.source_concept_id as procedure_source_concept_id,
# MAGIC   CAST(null as string) modifier_source_value,
# MAGIC   xw.target_concept_name
# MAGIC from viewDiag d
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on d.dx_code = xw.src_code and  xw.src_vocab_code = 'ICD10CM'
# MAGIC   join crisp_apr2021.person p on d.Research_Patient_Key = p.person_id
# MAGIC   join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = d.VisitsID_Reference_Key and v.person_id = d.Research_Patient_Key
# MAGIC   where xw.target_domain_id ='Procedure' and xw.src_vocab_code = 'ICD10CM' and d.VisitsID_Reference_Key is not null and d.dx_code is not null
# MAGIC   

# COMMAND ----------

## build df with source data 
dfProcedure = spark.sql("""
select distinct 
  cast(conv(substr(md5(pr.proc_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as procedure_occurrence_id,
  p.person_id,
  xw.target_concept_id as procedure_concept_id,
  pr.proc_date as procedure_date,
  pr.proc_datetime as procedure_datetime,
  32817 as procedure_type_concept_id,
   CAST(null as int) as modifier_concept_id,
  CAST(null as int) quantity,
  CAST(null as int) AS provider_id,
  v.visit_occurrence_id,
  cast(null as int) visit_detail_id,
  pr.procedureType as procedure_source_value,
  xw.source_concept_id as procedure_source_concept_id,
  CAST(null as string) modifier_source_value,
  xw.target_concept_name
  from viewProc pr
  join crisp_apr2021.c2o_code_xwalk xw on pr.procedureType = xw.src_code and pr.mapped_vocabulary_id = xw.src_vocab_code
  join crisp_apr2021.person p on pr.Research_Patient_Key = p.person_id
  join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = pr.VisitsID_Reference_Key and v.person_id = pr.Research_Patient_Key
  where xw.target_domain_id ='Procedure' and xw.src_vocab_code = pr.mapped_vocabulary_id and VisitsID_Reference_Key is not null and pr.procedureType is not null 
  
  union
  
  select distinct
  cast(conv(substr(md5(d.diag_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as procedure_occurrence_id,
  p.person_id,
  xw.target_concept_id as procedure_concept_id,
  v.visit_start_date as procedure_date,
  v.visit_start_datetime as procedure_datetime,
  32817 as procedure_type_concept_id,
  CAST(null as int) as modifier_concept_id,
  CAST(null as int) quantity,
  CAST(null as int) AS provider_id,
  v.visit_occurrence_id as visit_occurrence_id,
  cast(null as int) visit_detail_id,
  concat( d.dx_code, '|', xw.source_code_description) as procedure_source_value,
  xw.source_concept_id as procedure_source_concept_id,
  CAST(null as string) modifier_source_value,
  xw.target_concept_name
from viewDiag d
  join crisp_apr2021.c2o_code_xwalk xw on d.dx_code = xw.src_code and  xw.src_vocab_code = 'ICD10CM'
  join crisp_apr2021.person p on d.Research_Patient_Key = p.person_id
  join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = d.VisitsID_Reference_Key and v.person_id = d.Research_Patient_Key
  where xw.target_domain_id ='Procedure' and xw.src_vocab_code = 'ICD10CM' and d.VisitsID_Reference_Key is not null and d.dx_code is not null

""")

# COMMAND ----------

# Create a view or table to check for duplicates 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

tbl_procedure = "view_procedure_occurrence"
dfProcedure.createOrReplaceTempView(tbl_procedure) 

# COMMAND ----------

# MAGIC %sql
# MAGIC --check for dups
# MAGIC select distinct
# MAGIC   procedure_occurrence_id,
# MAGIC   person_id,
# MAGIC   procedure_concept_id,
# MAGIC   procedure_date,
# MAGIC   procedure_datetime,
# MAGIC   procedure_type_concept_id,
# MAGIC   modifier_concept_id,
# MAGIC   quantity,
# MAGIC   provider_id,
# MAGIC   visit_occurrence_id,
# MAGIC   visit_detail_id,
# MAGIC   procedure_source_value,
# MAGIC   procedure_source_concept_id,
# MAGIC   modifier_source_value,
# MAGIC   target_concept_name,
# MAGIC   count(*) cnt
# MAGIC  from view_procedure_occurrence
# MAGIC group by 
# MAGIC   procedure_occurrence_id,
# MAGIC   person_id,
# MAGIC   procedure_concept_id,
# MAGIC   procedure_date,
# MAGIC   procedure_datetime,
# MAGIC   procedure_type_concept_id,
# MAGIC   modifier_concept_id,
# MAGIC   quantity,
# MAGIC   provider_id,
# MAGIC   visit_occurrence_id,
# MAGIC   visit_detail_id,
# MAGIC   procedure_source_value,
# MAGIC   procedure_source_concept_id,
# MAGIC   modifier_source_value,
# MAGIC   target_concept_name
# MAGIC having cnt > 1

# COMMAND ----------

dfProcedure.count()
###1,353,540

# COMMAND ----------

## create procedure table 
####1.create procedure_occurrence table so that we can save the data for dqd
####
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="procedure_occurrence"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  procedure_occurrence_id bigint,
  person_id	int,
  procedure_concept_id int,
  procedure_date date,
  procedure_datetime timestamp,
  procedure_type_concept_id int,
  modifier_concept_id int,
  quantity int,
  provider_id int,
  visit_occurrence_id int,
  visit_detail_id int,
  procedure_source_value string,
  procedure_source_concept_id int,
  modifier_source_value	string,
  target_concept_name string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")


# COMMAND ----------

#######persist transformed data into measurement domain
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
dfProcedure.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/procedure_occurrence")


# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_apr2021.procedure_occurrence

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct procedure_occurrence_id) from crisp_apr2021.procedure_occurrence

# COMMAND ----------

# MAGIC %sql
# MAGIC /** do we have any procedure mapped to drug exposure ***/
# MAGIC select distinct   cdm_tbl, target_domain_id from crisp_apr2021.c2o_code_xwalk
# MAGIC where target_domain_id = 'Drug'
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC /*** select drug exposure data from procedure and save in the drug_exposure domain ***/
# MAGIC select distinct
# MAGIC   pr.proc_id as proc_id,
# MAGIC   md5(pr.proc_id) as hashed_id, 
# MAGIC   cast(conv(substr(md5(pr.proc_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as drug_exposure_id,
# MAGIC   p.person_id,
# MAGIC   xw.target_concept_id as drug_concept_id,
# MAGIC   pr.proc_date as drug_exposure_start_date,
# MAGIC   pr.proc_date as drug_exposure_start_datetime,
# MAGIC   cast(null as date) as drug_exposure_end_date,
# MAGIC   cast(null as timestamp) as drug_exposure_end_datetime,
# MAGIC   cast(null as date ) as verbatim_end_date,
# MAGIC   32817 as drug_type_concept_id,
# MAGIC   cast( null as string) as stop_reason,
# MAGIC   cast( null as int) as refills,
# MAGIC   cast( null as float) as quantity,
# MAGIC   cast( null as int) as days_supply,
# MAGIC   cast( null as string) as sig,
# MAGIC   0 as route_concept_id,
# MAGIC   cast( null as string) as lot_number,
# MAGIC   cast( null as int) as provider_id,
# MAGIC   v.visit_occurrence_id,
# MAGIC    cast( null as int) as visit_detail_id,
# MAGIC   concat( pr.procedureType, '|', xw.source_code_description ) as drug_source_value,
# MAGIC   xw.source_concept_id as drug_source_concept_id,
# MAGIC   cast( null as string ) as route_source_value,
# MAGIC   cast( null as string ) as dose_unit_source_value,
# MAGIC   xw.target_concept_name
# MAGIC from viewProc pr
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on pr.procedureType = xw.src_code and pr.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   join crisp_apr2021.person p on pr.Research_Patient_Key = p.person_id
# MAGIC   join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = pr.VisitsID_Reference_Key and v.person_id = pr.Research_Patient_Key
# MAGIC   where xw.target_domain_id ='Drug' and xw.src_vocab_code = pr.mapped_vocabulary_id and VisitsID_Reference_Key is not null and pr.procedureType is not null 

# COMMAND ----------

dfDrug = spark.sql("""
  select distinct
  cast(conv(substr(md5(pr.proc_id), 1, 15), 16, 10) as bigint) & 2251799813685247 as drug_exposure_id,
  p.person_id,
  xw.target_concept_id as drug_concept_id,
  pr.proc_date as drug_exposure_start_date,
  cast(pr.proc_date as timestamp) as drug_exposure_start_datetime,
  cast(null as date) as drug_exposure_end_date,
  cast(null as timestamp) as drug_exposure_end_datetime,
  cast(null as date ) as verbatim_end_date,
  32817 as drug_type_concept_id,
  cast( null as string) as stop_reason,
  cast( null as int) as refills,
  cast( null as float) as quantity,
  cast( null as int) as days_supply,
  cast( null as string) as sig,
  0 as route_concept_id,
  cast( null as string) as lot_number,
  cast( null as int) as provider_id,
  v.visit_occurrence_id,
   cast( null as int) as visit_detail_id,
  concat( pr.procedureType, '|', xw.source_code_description ) as drug_source_value,
  xw.source_concept_id as drug_source_concept_id,
  cast( null as string ) as route_source_value,
  cast( null as string ) as dose_unit_source_value,
  xw.target_concept_name
from viewProc pr
  join crisp_apr2021.c2o_code_xwalk xw on pr.procedureType = xw.src_code and pr.mapped_vocabulary_id = xw.src_vocab_code
  join crisp_apr2021.person p on pr.Research_Patient_Key = p.person_id
  join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = pr.VisitsID_Reference_Key and v.person_id = pr.Research_Patient_Key
  where xw.target_domain_id ='Drug' and xw.src_vocab_code = pr.mapped_vocabulary_id and VisitsID_Reference_Key is not null and pr.procedureType is not null 
""")

# COMMAND ----------

# Create a view in order to check for duplicates 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
tbl_drug = "viewDrug"
dfDrug.createOrReplaceTempView(tbl_drug) 

# COMMAND ----------

# MAGIC %sql
# MAGIC /*** check for dups ***/
# MAGIC select distinct
# MAGIC   drug_exposure_id,
# MAGIC   person_id,
# MAGIC   drug_concept_id,
# MAGIC   drug_exposure_start_date,
# MAGIC   drug_exposure_start_datetime,
# MAGIC   drug_exposure_end_date,
# MAGIC   drug_exposure_end_datetime,
# MAGIC   verbatim_end_date,
# MAGIC   drug_type_concept_id,
# MAGIC   stop_reason,
# MAGIC   refills,
# MAGIC   quantity,
# MAGIC   days_supply,
# MAGIC   sig,
# MAGIC   route_concept_id,
# MAGIC   lot_number,
# MAGIC   provider_id,
# MAGIC   visit_occurrence_id,
# MAGIC   visit_detail_id,
# MAGIC   drug_source_value,
# MAGIC   drug_source_concept_id,
# MAGIC   route_source_value,
# MAGIC   dose_unit_source_value,
# MAGIC   target_concept_name,
# MAGIC   count(*) cnt
# MAGIC  from viewDrug
# MAGIC group by 
# MAGIC   drug_exposure_id,
# MAGIC   person_id,
# MAGIC   drug_concept_id,
# MAGIC   drug_exposure_start_date,
# MAGIC   drug_exposure_start_datetime,
# MAGIC   drug_exposure_end_date,
# MAGIC   drug_exposure_end_datetime,
# MAGIC   verbatim_end_date,
# MAGIC   drug_type_concept_id,
# MAGIC   stop_reason,
# MAGIC   refills,
# MAGIC   quantity,
# MAGIC   days_supply,
# MAGIC   sig,
# MAGIC   route_concept_id,
# MAGIC   lot_number,
# MAGIC   provider_id,
# MAGIC   visit_occurrence_id,
# MAGIC   visit_detail_id,
# MAGIC   drug_source_value,
# MAGIC   drug_source_concept_id,
# MAGIC   route_source_value,
# MAGIC   dose_unit_source_value,
# MAGIC   target_concept_name
# MAGIC having cnt > 1

# COMMAND ----------

 ####1.create drug_exposure table 
####
###dbname= "crisp_apr2021"
###path="crisp-covid/{}".format(dbname)

tablename="drug_exposure"
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  drug_exposure_id bigint,
  person_id	int,
  drug_concept_id int,
  drug_exposure_start_date date,
  drug_exposure_start_datetime timestamp,
  drug_exposure_end_date date,
  drug_exposure_end_datetime timestamp,
  verbatim_end_date	date,
  drug_type_concept_id int,
  stop_reason string,
  refills int,
  quantity float,
  days_supply int,
  sig string,
  route_concept_id int,
  lot_number string,
  provider_id int,
  visit_occurrence_id int,
  visit_detail_id int,
  drug_source_value string,
  drug_source_concept_id int,
  route_source_value string,
  dose_unit_source_value string,
  target_concept_name string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

#######persist transformed data into drug exposure domain domain
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
dfDrug.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/drug_exposure")


# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_apr2021.drug_exposure

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(drug_exposure_id) from crisp_apr2021.drug_exposure

# COMMAND ----------

# MAGIC %sql
# MAGIC /** do we have any procedure mapped to drug exposure ***/
# MAGIC select distinct   cdm_tbl, target_domain_id from crisp_apr2021.c2o_code_xwalk
# MAGIC where target_domain_id = 'Device'
# MAGIC

# COMMAND ----------

### insert to device_exposure