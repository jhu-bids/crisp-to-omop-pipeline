# Databricks notebook source
##dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/')

dbutils.widgets.removeAll()
dbutils.widgets.text("parquetFilePath", "/mnt/crisp-covid/sftp/JHU_Full_Load_09_08_2022_Parquet/", "CRISP parquet file path")
dbutils.widgets.text("databaseName", "crisp_08sept2022", "CRISP database name")
dbutils.widgets.text("omop vocabulary files", "omop_vocab", "OMOP vocabulary database name")
dbutils.widgets.text("previousDatabaseName", "crisp_sep2022", "Previous Database name")
path=dbutils.widgets.get("parquetFilePath")
databaseName=dbutils.widgets.get("databaseName")
previousDatabaseName=dbutils.widgets.get("previousDatabaseName")

# COMMAND ----------

### Note, Vaccination data files are already merged in with Procedures etl files - prcedures to drug_exposure steps.
### Stephanie Hong 11/11/21
###"${parquetFilePath}Covid19_Vaccinations_File"

# COMMAND ----------

from pyspark.sql.functions import col, when, lit, udf, to_date, to_timestamp
from pyspark.sql import functions as F
from datetime import datetime
from pyspark.sql import types as T
from pyspark.sql.types import DateType
from pyspark.sql.functions import date_format



patientFile = path+'Patient_File'
vaccFile = path+'Covid19_Vaccinations_File'


dfPatient = spark.read.parquet(patientFile)
dfVacc = spark.read.parquet(vaccFile)


spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
dfPatient = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Patient_File')
dfVacc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Covid19_Vaccinations_File')

###VaccinationData- in 09/20/2021
dfVacc = dfVacc.withColumn("vacc_id", F.concat_ws("-", "Research_Patient_Key","vaccination_date","manufacturer","vaccine_lot_id","ADMINISTERING_ORG_NAME","Administering_Org_Facility_System_Name"))
dfVacc = dfVacc.withColumn("vacc_date", to_date(dfVacc['vaccination_date'], 'MM/dd/yyyy'))

# COMMAND ----------

# MAGIC %sql 
# MAGIC CREATE TABLE if not exists ${databaseName}.vaccSepTableFromParquet
# MAGIC USING parquet
# MAGIC OPTIONS (path "${parquetFilePath}Covid19_Vaccinations_File")

# COMMAND ----------

vc_tbl_name = "viewVacc"
dfVacc.createOrReplaceTempView(vc_tbl_name)

# COMMAND ----------

####
####vaccination data to drug exposure has already added from the procedures to drug code
####

path="crisp-covid/warehouse/"+databaseName
tablename="vaccinationDrugExposure"


spark.sql(f"""CREATE OR REPLACE TABLE {databaseName}.{tablename}( 
  procedure_occurrence_id bigint,
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"

""")
