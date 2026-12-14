# Databricks notebook source
##dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/')
dbutils.fs.ls('/mnt/crisp-covid/sftp/')
dbutils.widgets.removeAll()
dbutils.widgets.text("parquetFilePath", "", "CRISP parquet file path")
dbutils.widgets.text("databaseName", "", "CRISP database name")
dbutils.widgets.text("omop vocabulary files", "", "OMOP vocabulary database name")
dbutils.widgets.text("previousDatabaseName", "crisp_sep2022", "Previous Database name")
path=dbutils.widgets.get("parquetFilePath")
databaseName=dbutils.widgets.get("databaseName")
databaseName_old=dbutils.widgets.get("previousDatabaseName")

# COMMAND ----------

## Set the file path to the new payload parquet files 
## set file path for the following set of parquet files
## 
path=dbutils.widgets.get("parquetFilePath")
patientFile = path+'Patient_File'
print(patientFile)


#encFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientVisits_output_File'
#genderFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Missing_gender_File'
#diagnosisFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientDiagnosisVisits_output_File'
#procFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientProcedureVisits_output_File'
#labFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/All_Lab_observations_output_File'
#cvLabFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_File'
#cvLabUndupFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_unduplicated_File'
#vaccFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Covid19_Vaccinations_File'

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
#Read the contents of the parquet file into a dataframe
dfPatient = spark.read.parquet(patientFile)

# COMMAND ----------

dfPatient= dfPatient.drop_duplicates()
patCount = dfPatient.select('Research_Patient_Key').distinct().count()
patCount
##4,349,706
##6,103,600

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from ${databaseName}.location limit 5

# COMMAND ----------

# MAGIC %sql
# MAGIC  select parquetFilePath as test

# COMMAND ----------


tablename='qualitative_result_xwalk'
path="crisp-covid/warehouse/"+databaseName

# create table IF NOT EXISTS ${databaseName}.qualitative_result_xwalk
# deep clone ${databaseName_old}.qualitative_result_xwalk
# location "crisp-covid/warehouse/"+databaseName

spark.sql(f"""CREATE OR REPLACE TABLE {databaseName}.{tablename}
deep clone {databaseName_old}.qualitative_result_xwalk
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

