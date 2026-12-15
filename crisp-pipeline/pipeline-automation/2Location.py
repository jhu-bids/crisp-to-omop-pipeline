# Databricks notebook source
# MAGIC %md
# MAGIC ## Create location table

# COMMAND ----------

##dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/')
dbutils.fs.ls('/mnt/crisp-covid/sftp/')
dbutils.widgets.removeAll()
dbutils.widgets.text("parquetFilePath", "/mnt/crisp-covid/sftp/JHU_Full_Load_09_08_2022_Parquet/", "CRISP parquet file path")
dbutils.widgets.text("databaseName", "crisp_08sept2022", "CRISP database name")
dbutils.widgets.text("omop vocabulary files", "omop_vocab", "OMOP vocabulary database name")
dbutils.widgets.text("previousDatabaseName", "crisp_sep2022", "Previous Database name")
path=dbutils.widgets.get("parquetFilePath")
databaseName=dbutils.widgets.get("databaseName")
previousDatabaseName=dbutils.widgets.get("previousDatabaseName")

# COMMAND ----------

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

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
#Read the contents of the parquet file into a dataframe
dfPatient = spark.read.parquet(patientFile)
##dfEnc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientVisits_output_masked_File')
dfEnc = spark.read.parquet(encFile)
dfGender = spark.read.parquet(genderFile)
dfVisit = spark.read.parquet(visitFile)
dfDiagnosis = spark.read.parquet(diagnosisFile)
dfProc = spark.read.parquet(procFile)
dfLabs = spark.read.parquet(labFile)
dfCVLabs = spark.read.parquet(cvLabFile)
dfCVLabsUndup = spark.read.parquet(cvLabUndupFile)
## no vaccination file?
dfVacc = spark.read.parquet(vaccFile)

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

