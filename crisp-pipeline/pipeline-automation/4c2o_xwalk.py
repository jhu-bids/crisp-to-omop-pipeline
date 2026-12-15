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

### rebuild c2o_xwalk map using the newly loaded payload and new omop vocabulary tables.
### codes from the diag/ proc/ Labs/ cvLabs / covid correction map are updated in the c2o_xwalk mapping table  
### Edit History: 
### Date:   Author   : Comments
### 11/8/21 S. Hong  : September2021 payload is updated in October2021 with the omop_vocab_20210727 vocabulary table
### 5/1/2023 Yvette: update the hard-wired path to automate the script

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create location table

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
visitFile= path+'PatientVisits_output_File'
patientFile = path+'Patient_File'
diagnosisFile = path+'PatientDiagnosisVisits_output_File'


dfPatient = spark.read.parquet(patientFile)
dfVisit = spark.read.parquet(visitFile)
dfDiagnosis = spark.read.parquet(diagnosisFile)
dfProc = spark.read.parquet(procFile)
dfLabs = spark.read.parquet(labFile)
dfCVLabs = spark.read.parquet(cvLabFile)
dfVacc = spark.read.parquet(vaccFile)

##df - ssh, changed this time dbfs: prefix is required for full path info 
# dfPatient = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Patient_File/')
# dfVisit = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientVisits_output_File/')
# dfDiagnosis = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientDiagnosisVisits_output_File/')
# dfProc = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/PatientProcedureVisits_output_File/')
# dfLabs = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/All_Lab_observations_output_File/')
# dfCVLabs = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/NEDSS_Test_Output_File/')
# dfVacc = spark.read.parquet('dbfs:/mnt/crisp-covid/sftp/JHU_Full_Load_09_20_2021_Parquet/Covid19_Vaccinations_File/')

##5,285,011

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

# Create a view 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

tbl_name = "viewPatient"
dfPatient.createOrReplaceTempView(tbl_name)

tblName = "viewEnc"
dfVisit.createOrReplaceTempView(tblName)

diag_table_name = "viewDiag"
dfDiagnosis.createOrReplaceTempView(diag_table_name) 

proc_table_name = "viewProc"
dfProc.createOrReplaceTempView(proc_table_name) 

lab_table_name = "viewLabs"
dfLabs.createOrReplaceTempView(lab_table_name) 

cvlab_table_name = "viewCVLabs"
dfCVLabs.createOrReplaceTempView(cvlab_table_name) 

vacc_table_name = "viewVacc"
dfVacc.createOrReplaceTempView(vacc_table_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create c2o_xwalk

# COMMAND ----------

### note : 
### all the LOINC codes present in the covid_correction table is added to the xwalk map, incase they are used from the newly submitted payload.
###
dfXwalk = spark.sql(f"""
WITH CTE_VOCAB_MAP AS 
       (
                   
          SELECT c.concept_code AS SOURCE_CODE, c.concept_id AS SOURCE_CONCEPT_ID, c.concept_name AS SOURCE_CODE_DESCRIPTION, c.vocabulary_id AS SOURCE_VOCABULARY_ID,
                                  c.domain_id AS SOURCE_DOMAIN_ID, c.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
                                  c.VALID_START_DATE AS SOURCE_VALID_START_DATE, c.VALID_END_DATE AS SOURCE_VALID_END_DATE, c.INVALID_REASON AS SOURCE_INVALID_REASON,
                                  c1.concept_id AS TARGET_CONCEPT_ID, c1.concept_name AS TARGET_CONCEPT_NAME, c1.VOCABULARY_ID AS TARGET_VOCABULARY_ID, c1.domain_id AS TARGET_DOMAIN_ID, c1.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
                                  c1.INVALID_REASON AS TARGET_INVALID_REASON, c1.standard_concept AS TARGET_STANDARD_CONCEPT
                   FROM omop_vocab.concept C
                         JOIN omop_vocab.concept_relationship CR
                                    ON C.CONCEPT_ID = CR.CONCEPT_ID_1
                                    AND CR.invalid_reason IS NULL
                                    AND lower(cr.relationship_id) = 'maps to'
                          JOIN omop_vocab.concept C1
                                    ON CR.CONCEPT_ID_2 = C1.CONCEPT_ID
                                    AND C1.INVALID_REASON IS NULL
        )   
        SELECT distinct 'Diagnosis' as CDM_TBL, 
        dx_code as src_code, 
        mapped_vocabulary_id as src_vocab_code,
        source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
        target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
        FROM cte_vocab_map
        join viewDiag f
        on source_code = dx_code and source_vocabulary_id = f.mapped_vocabulary_id
        where target_standard_concept = 'S' 
        union
        SELECT distinct 'Procedure' as CDM_TBL, 
        procedureType as src_code, 
        mapped_vocabulary_id as src_vocab_code,
        source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
        target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
        FROM cte_vocab_map
        join viewProc p
        on upper(source_code) = upper(trim(procedureType)) and  source_vocabulary_id = p.mapped_vocabulary_id
        where target_standard_concept = 'S' and procedureType is not null
        union
        SELECT distinct 'Measurement1' as CDM_TBL, 
        l.LoincCode as src_code, 
        'LOINC' as src_vocab_code,
        source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
        target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
        FROM cte_vocab_map
        join viewLabs l on upper(source_code) = upper(trim( LoincCode)) and source_vocabulary_id = 'LOINC'
        where target_standard_concept = 'S' and LoincCode is not null
        union
        SELECT distinct 'Measurement2' as CDM_TBL, 
        l.observationID as src_code, 
        'LOINC' as src_vocab_code,
        source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
        target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
        FROM cte_vocab_map
        join viewCVLabs l on upper(source_code) = upper(trim( observationID)) and source_vocabulary_id = 'LOINC'
        where target_standard_concept = 'S' and observationID is not null
        union
        SELECT distinct 'Measurement3' as CDM_TBL, 
        map.corrected_code as src_code, 
        'LOINC' as src_vocab_code,
        source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
        target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
        FROM cte_vocab_map
        join {previousDatabaseName}.crisp_covid_correction map on upper(trim(map.corrected_code)) = upper(trim(source_code))
        and source_vocabulary_id = 'LOINC'
        where target_standard_concept = 'S' and corrected_code is not null
""")


# COMMAND ----------

# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

c2o_table_name = "view_c2o_xwalk"
dfXwalk.createOrReplaceTempView(c2o_table_name) 

# COMMAND ----------

## some settings to set before reading parquet files
spark.sql("set spark.databricks.delta.autoCompact.enabled = true")
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
spark.sql("set spark.databricks.delta.autoOptimize.optimizeWrite.enabled=true")
spark.sql("set spark.databricks.delta.commitValidation.enabled=false")
#####################################################
## create the table

path="crisp-covid/warehouse/"+databaseName
tablename="c2o_code_xwalk"
location= "/mnt/{path}/{tablename}"

spark.sql(f"""CREATE TABLE if not exists {databaseName}.{tablename}( 
cdm_tbl string,
src_code string, 
src_vocab_code string, 
source_code string, 
source_concept_id int, 
source_code_description string, 
source_vocabulary_id string, 
source_domain_id string, 
target_concept_id int, 
target_concept_name string, 
target_vocabulary_id string, 
target_domain_id string, 
target_concept_class_id string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------


tablename="c2o_code_xwalk"

# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# persist the data to the table for later access. 
##dfXwalk.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/c2o_code_xwalk")
dfXwalk.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").saveAsTable(f"{databaseName}.{tablename}")


# COMMAND ----------

# MAGIC %md
# MAGIC ## Create corrected_loinc_xwalk

# COMMAND ----------

##dbname= "crisp_sep2021"
##path="crisp-covid/{}".format(dbname)
##location ="/mnt/crisp-covid/crisp_sep2021/corrected_loinc_xwalk"
tablename="corrected_loinc_xwalk"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {databaseName}.{tablename}( 
observationID string, 
ObservationName string, 
lab_name string,
corrected_code string,
mapped_code string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
""")

# COMMAND ----------

####### generate the visit type cross walk table
corrected_loinc_xwalk = spark.sql(f"""
select observationID, ObservationName, lab_name, corrected_code,
case when observationID not like '%-%' then corrected_code
when observationID like '%-%' then observationID 
end as mapped_code 
from viewCVLabs cvlab
left join {databaseName}.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
""")

# COMMAND ----------

# Persist the visit cross walktable created from above 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
tablename= "corrected_loinc_xwalk"
# persist the data to the table for later access. 
##corrected_loinc_xwalk.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/corrected_loinc_xwalk")
corrected_loinc_xwalk.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").saveAsTable(f"{databaseName}.{tablename}")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_08sept2022.c2o_code_xwalk 

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_08sept2022.corrected_loinc_xwalk 

# COMMAND ----------

# MAGIC %sql
# MAGIC select CDM_TBL, count(*) from crisp_08sept2022.c2o_code_xwalk group by CDM_TBL

# COMMAND ----------

# MAGIC %sql
# MAGIC select CDM_TBL, count(*) from crisp_08sept2022.c2o_code_xwalk group by CDM_TBL

# COMMAND ----------

# MAGIC %sql
# MAGIC select CDM_TBL, count(*) from crisp_jan2022.c2o_code_xwalk group by CDM_TBL

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_08sept2022.corrected_loinc_xwalk 

# COMMAND ----------

