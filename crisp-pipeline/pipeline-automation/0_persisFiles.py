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

dfPatient= dfPatient.drop_duplicates()
patCount = dfPatient.select('Research_Patient_Key').distinct().count()
patCount
##6,103,600

# COMMAND ----------

##dfEnc = dfEnc.drop_duplicates()
encCount = dfEnc.select('Research_Patient_Key').count()
encCount
##18,110,514

# COMMAND ----------

visitCount = dfVisit.select('Research_Patient_Key', 'VisitsID_Reference_Key').distinct().count()
##18,110,514
##dfVisit.createOrReplaceTempView('viewVisit')
visitCount

# COMMAND ----------

genderCount = dfGender.select('Research_Patient_Key').distinct().count()
genderCount
#67,010 distinct with research patient key

# COMMAND ----------

dfDiagnosis = dfDiagnosis.drop_duplicates()
diagCount = dfDiagnosis.select('Research_Patient_Key', 'VisitsID_Reference_Key').count()

##135,764,905 before dups
##98,652,340- patient/visit key count 59,420,821

##display(dfDiagnosis)
diagCount 
##98,652,340

# COMMAND ----------

dfProc = dfProc.drop_duplicates()
procCount = dfProc.distinct().count()
##96,116,022 - patient key 86,938,771
procCountPatientVisit = dfProc.select('Research_Patient_Key', 'VisitsID_Reference_Key').count()

procCountPatientVisit
##96,116,022

# COMMAND ----------

procCount

# COMMAND ----------

dfLabs = dfLabs.drop_duplicates()
#labCount = dfLabs.select('Research_Patient_Key','VisitsID_Reference_Key').distinct().count()
labCount = dfLabs.distinct().count()
labCount 
##1,116,920,526 count labs after de-dup

# COMMAND ----------

dfCVLabs = dfCVLabs.drop_duplicates()
#cvLabCount = dfCVLabs.select('Research_Patient_Key','SourceCaretAccessionNumber','OrderID').distinct().count()
cvLabCount = dfCVLabs.distinct().count()
cvLabCount
##26,694,663


# COMMAND ----------

dfVacc= dfVacc.drop_duplicates()
#vacCount = dfVacc.select('research_patient_key', 'vaccination_date').distinct().count()
vacCount = dfVacc.distinct().count()
###display(dfVacc) 
## research_patient_key, vaccination_date, manufacturer, vaccine_lot_id, ADMINISTRATION_ORG_NAME, Administration_Org_Facility_System_Name
###6,340,629
###6,337,099 de-dup patient key and vaccination date
###6,340,629 raw count after de-dup
vacCount


# COMMAND ----------

### prep parsed data for views
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.functions import sha2, concat_ws

dfPatient = dfPatient.withColumn("loc_id0", F.concat_ws("-", "patient_zip", "census_block", "census_geoid"))
display(dfPatient)

# COMMAND ----------

## create views
dfPatient.createOrReplaceTempView('viewPatient')
dfGender.createOrReplaceTempView('viewGender')

dfEnc.createOrReplaceTempView('viewEncounter')
dfVisit.createOrReplaceTempView('viewVisit')

dfDiagnosis.createOrReplaceTempView('viewDiagnosis')
dfProc.createOrReplaceTempView('viewProcedure')

dfLabs.createOrReplaceTempView('viewLabs')
dfCVLabs.createOrReplaceTempView('viewCVLabs')
dfVacc.createOrReplaceTempView('viewVaccine')

# COMMAND ----------



# COMMAND ----------



# COMMAND ----------



# COMMAND ----------

# observation ID mapped and add an addtional column for it (mapped_loinc_code)

# COMMAND ----------

tablename='CVLabs'
dfCVLabs.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").saveAsTable(f"{databaseName}.{tablename}")

# COMMAND ----------

