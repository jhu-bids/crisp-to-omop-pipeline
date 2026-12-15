# Databricks notebook source
##dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/')
dbutils.widgets.removeAll()
dbutils.widgets.text("parquetFilePath", "", "CRISP parquet file path")
dbutils.widgets.text("parquetPatientFileName", "", "CRISP parquet patient file")
dbutils.widgets.text("databaseName", "", "CRISP database name")
dbutils.widgets.text("omopdatabasename", "", "OMOP vocabulary database name")

# COMMAND ----------

##patientFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Patient_File'
filePath = dbutils.widgets.get("parquetFilePath")
syncPatientFileName = dbutils.widgets.get("parquetPatientFileName")

# COMMAND ----------

print (filePath+syncPatientFileName)

# COMMAND ----------

## Set the file path to the new payload parquet files 
## set file path for the following set of parquet files
## 
patientFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Patient_File'
encFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientVisits_output_File'
genderFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Missing_gender_File'
diagnosisFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientDiagnosisVisits_output_File'
procFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientProcedureVisits_output_File'
labFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/All_Lab_observations_output_File'
cvLabFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_File'
cvLabUndupFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_unduplicated_File'
vaccFile = '/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Covid19_Vaccinations_File'