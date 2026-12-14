# Databricks notebook source
##dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/')
dbutils.fs.ls('/mnt/crisp-covid/sftp/')
dbutils.widgets.removeAll()
dbutils.widgets.text("parquetFilePath", "/mnt/crisp-covid/sftp/JHU_Full_Load_09_08_2022_Parquet/", "CRISP parquet file path")
dbutils.widgets.text("databaseName", "crisp_08sept2022", "CRISP database name")
dbutils.widgets.text("omop vocabulary files", "", "OMOP vocabulary database name")
dbutils.widgets.text("previousDatabaseName", "crisp_sep2022", "Previous Database name")
path=dbutils.widgets.get("parquetFilePath")
databaseName=dbutils.widgets.get("databaseName")
previousDatabaseName=dbutils.widgets.get("previousDatabaseName")

# COMMAND ----------

### create the location table --------------update the following variables
path=dbutils.widgets.get("parquetFilePath")
tablename="test1"
location = "/mnt/{path}/{tablename}"


### process diagnosis/procedures/labs/covid labs
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
spark.sql("set spark.databricks.delta.autoCompact.enabled = true")
spark.sql("set spark.databricks.delta.autoOptimize.optimizeWrite=true")
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
spark.sql("SET spark.databricks.delta.overwriteSchema=true") 
spark.sql("set spark.databricks.delta.commitValidation.enabled=false")


#set file path for the following set of parquet files

diagFile = path+'PatientDiagnosisVisits_output_File'
procFile = path+'PatientProcedureVisits_output_File'
labFile =path+'All_Lab_observations_output_File'
cvLabFile = path+'NEDSS_Test_Output_File'
vaccFile = path+'Covid19_Vaccinations_File'

##df - ssh, changed this time dbfs: prefix is required for full path info 
dfPatient = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Patient_File/')
dfVisit = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientVisits_output_File/')
dfDiagnosis = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientDiagnosisVisits_output_File/')
dfProc = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientProcedureVisits_output_File/')
dfLabs = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/All_Lab_observations_output_File/')
dfCVLabs = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_File/')
dfVacc = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Covid19_Vaccinations_File/')


# COMMAND ----------

from pyspark.sql.functions import lit
from pyspark.sql.functions import length
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.functions import sha2, concat_ws

dfDiagnosis = dfDiagnosis.withColumn("dx_code", F.concat(dfDiagnosis.Diagnosis.substr(1,3), lit('.'), dfDiagnosis.Diagnosis.substr(4, 10)))
dfDiagnosis = dfDiagnosis.withColumn("mapped_vocabulary_id", lit("ICD10CM"))
dfProc = dfProc.withColumn("mapped_vocabulary_id", lit("ICD10PCS"))

# COMMAND ----------

cvlab_table_name = "viewCVLabs"
dfCVLabs.createOrReplaceTempView(cvlab_table_name) 

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from viewCVLabs
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from viewCVLabs where observationID not in ('94500-6','94309-2','94558-4','94316-7','95209-3','94534-5','94559-2','94720-0','94533-7','95409-9','94565-9','94845-5','94531-1','94759-8','94502-2','94745-7','96119-3','95423-0','94505-5','95425-5','94500-6','95941-1','94314-2','COVID19','94760-6')

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_08sept2022.corrected_loinc_xwalk
# MAGIC -- 14102520
# MAGIC -- 18767491 2022 jan

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_sep2022.crisp_covid_correction

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_08sept2022.c2o_code_xwalk where  CDM_TBL in ('Measurement3')

# COMMAND ----------

# MAGIC %sql
# MAGIC with df as (
# MAGIC select observationID, ObservationName, lab_name, corrected_code,
# MAGIC case when observationID not like '%-%' then corrected_code
# MAGIC when observationID like '%-%' then observationID 
# MAGIC end as mapped_code 
# MAGIC from viewCVLabs cvlab
# MAGIC left join crisp_08sept2022.crisp_covid_correction map on cvlab.ObservationName = map.lab_name )
# MAGIC select * from df where observationID = 'TJ10-8'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_08sept2022.c2o_code_xwalk where  CDM_TBL in ('Measurement2','Measurement3')

# COMMAND ----------

dfCVLabs = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_File/')

# COMMAND ----------

# MAGIC %sql
# MAGIC select observationID, ObservationName, lab_name, corrected_code,
# MAGIC case when observationID not like '%-%' then corrected_code
# MAGIC when observationID like '%-%' then observationID 
# MAGIC end as mapped_code 
# MAGIC from viewCVLabs cvlab
# MAGIC left join crisp_08sept2022.crisp_covid_correction map on cvlab.ObservationName = map.lab_name

# COMMAND ----------

# MAGIC %sql 
# MAGIC with df as (
# MAGIC select observationID, ObservationName, lab_name, corrected_code,
# MAGIC case when observationID not like '%-%' then corrected_code
# MAGIC when observationID like '%-%' then observationID 
# MAGIC end as mapped_code 
# MAGIC from viewCVLabs cvlab
# MAGIC left join crisp_08sept2022.crisp_covid_correction map on cvlab.ObservationName = map.lab_name)
# MAGIC select count(*) from df
# MAGIC --14102520

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct observationID, ObservationName from viewCVLabs 
# MAGIC where observationID like '%-%'

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select count (*) from viewCVLabs where observationID in ('CL-A-COVD','LGC-A-COVH','AAMC-SARS-COV2','RAPID-SARSCOV','XPERT-SARS','AAMC-SARS-COV2','COVID-19.L')
# MAGIC --'SARS-CoV-2'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_08sept2022.crisp_covid_correction

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select distinct observationID from viewCVLabs

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct observationID, ObservationName from viewCVLabs 
# MAGIC where observationID in ('COVID19XPT','SARSCOV-DIRECT','Number of','ZC19R','XGENECOVID','COVNONPUIIHAG','COV2TMAINTER','ASARSCOV2','SARS-CoV-2','Is this te','COVID19INTSAL','SARSCOV2INTER','ELRCOVD','86028538','140141','1230400299','164069','Date of pr','COVIDAG','269671035','COVID-19','144','20447-9','COVID19PCR','CR2G','CORONANONLY','SARSCOV2BRSAL','1223540','Has the pa','AAMC-SARS-COV2','XPERT-SARS','147903','COVID19','CORONANOWOS','SARSR','COVIDMMC','SOF_COVSOF','ELRCOVND','LGC-A-COVH','CL-A-COVD','268178137','SARS coronavirus 2 N gene:ThreshNum:Pt:XXX:Qn:Probe.amp.tar','ZC19S','ZC19E','609471','164057','1174116109','SARSCOV','RAPID-SARSCOV','1231000426','ZC19B','521553052','COVSIEMTEST','SARS-COV-2','1231000446','COVID-19.L','TJ18-1','609435','CVBSR','COVIDIGGMMC','COVID19INTAN','TOXCDIFF','SARSCoV19VAAA','TJ10-8','63','1231000424','164035','COVID19INTMT','XPSARCOVINTER','SARSCoV2','LABCOVID48','IMO0001','1223544')

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from crisp_08sept2022.crisp_covid_correction