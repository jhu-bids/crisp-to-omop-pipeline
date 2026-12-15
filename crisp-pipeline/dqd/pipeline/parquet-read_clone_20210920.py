# Databricks notebook source
# MAGIC %md
# MAGIC ## read parquet file (folder)

# COMMAND ----------

#Read the contents of the mounted ADLS container
dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/')

# COMMAND ----------

# MAGIC %fs
# MAGIC
# MAGIC ls /mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet

# COMMAND ----------

# Read parquet file into DataFrame, all at once
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
dfPt = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Patient_File/')
dfLab = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/All_Lab_observations_output_File/')
dfMissingGender = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Missing_gender_File/')
dfNedss = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_File/')
dfNedssDeDup = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_unduplicated_File/')
dfDiag = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientDiagnosisVisits_output_File/')
dfProc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientProcedureVisits_output_File/')
dfVisit = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientVisits_output_File/')
dfVac = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Covid19_Vaccinations_File/')

# COMMAND ----------

dfVac.count()

# COMMAND ----------

dfPt.count()

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from omop_vocab_20210727.concept limit 100; 

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC describe table omop_vocab_20210727.concept;

# COMMAND ----------

display(dfPt.head(10))

# COMMAND ----------

dfVisit.count()

# COMMAND ----------

dfLab.count()

# COMMAND ----------

display(dfLab)

# COMMAND ----------

display(dfNedss)

# COMMAND ----------

dfNedss.count()

# COMMAND ----------

#create a table from the parquet file, run only one time
##
# %sql
# CREATE TABLE sampleParquet
# USING parquet
# OPTIONS (path "/mnt/crisp-covid/sftp/part-00000-tid-4629964553820115959-21762a5f-9a05-4098-9102-262f82c986c9-1360-1-c000.snappy.parquet")


# COMMAND ----------

# MAGIC %sql
# MAGIC --query that table in a sql frame instead
# MAGIC -- SELECT * from sampleParquet LIMIT 250;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- this one should return 1000 records
# MAGIC select count(Research_Patient_Key) as cnt from sampleParquet;

# COMMAND ----------

dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientProcedureVisits_output_masked_File')

# COMMAND ----------

spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
df = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientVisits_output_masked_File/part-00000-tid-1293491045842041554-69abfb97-19b4-4ba7-91ee-86baae36d31c-45636-1-c000.snappy.parquet')
display(df)