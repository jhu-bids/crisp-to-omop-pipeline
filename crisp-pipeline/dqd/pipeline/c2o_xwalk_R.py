# Databricks notebook source
dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet')

# COMMAND ----------

### process diagnosis/procedures/labs/covid labs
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

from pyspark.sql.functions import lit
from pyspark.sql.functions import length
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.functions import sha2, concat_ws

dfDiagnosis = dfDiagnosis.withColumn("dx_code", F.concat(dfDiagnosis.Diagnosis.substr(1,3), lit('.'), dfDiagnosis.Diagnosis.substr(4, 10)))
dfDiagnosis = dfDiagnosis.withColumn("mapped_vocabulary_id", lit("ICD10CM"))
dfProc = dfProc.withColumn("mapped_vocabulary_id", lit("ICD10PCS"))


# COMMAND ----------

display(dfDiagnosis)

# COMMAND ----------

display(dfProc)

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

# COMMAND ----------

# MAGIC %sql
# MAGIC --test code
# MAGIC WITH CTE_VOCAB_MAP AS 
# MAGIC        (
# MAGIC                    
# MAGIC           SELECT c.concept_code AS SOURCE_CODE, c.concept_id AS SOURCE_CONCEPT_ID, c.concept_name AS SOURCE_CODE_DESCRIPTION, c.vocabulary_id AS SOURCE_VOCABULARY_ID,
# MAGIC                                   c.domain_id AS SOURCE_DOMAIN_ID, c.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
# MAGIC                                   c.VALID_START_DATE AS SOURCE_VALID_START_DATE, c.VALID_END_DATE AS SOURCE_VALID_END_DATE, c.INVALID_REASON AS SOURCE_INVALID_REASON,
# MAGIC                                   c1.concept_id AS TARGET_CONCEPT_ID, c1.concept_name AS TARGET_CONCEPT_NAME, c1.VOCABULARY_ID AS TARGET_VOCABULARY_ID, c1.domain_id AS TARGET_DOMAIN_ID, c1.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
# MAGIC                                   c1.INVALID_REASON AS TARGET_INVALID_REASON, c1.standard_concept AS TARGET_STANDARD_CONCEPT
# MAGIC                    FROM crisp_omop_2.concept C
# MAGIC                          JOIN crisp_omop_2.concept_relationship CR
# MAGIC                                     ON C.CONCEPT_ID = CR.CONCEPT_ID_1
# MAGIC                                     AND CR.invalid_reason IS NULL
# MAGIC                                     AND lower(cr.relationship_id) = 'maps to'
# MAGIC                           JOIN crisp_omop_2.concept C1
# MAGIC                                     ON CR.CONCEPT_ID_2 = C1.CONCEPT_ID
# MAGIC                                     AND C1.INVALID_REASON IS NULL
# MAGIC         )   
# MAGIC         SELECT distinct 'Diagnosis' as CDM_TBL, 
# MAGIC         dx_code as src_code, 
# MAGIC         mapped_vocabulary_id as src_vocab_code,
# MAGIC         source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
# MAGIC         target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
# MAGIC         FROM cte_vocab_map
# MAGIC         join viewDiag f
# MAGIC         on source_code = dx_code and source_vocabulary_id = f.mapped_vocabulary_id
# MAGIC         where target_standard_concept = 'S' 

# COMMAND ----------

dfXwalk = spark.sql("""
WITH CTE_VOCAB_MAP AS 
       (
                   
          SELECT c.concept_code AS SOURCE_CODE, c.concept_id AS SOURCE_CONCEPT_ID, c.concept_name AS SOURCE_CODE_DESCRIPTION, c.vocabulary_id AS SOURCE_VOCABULARY_ID,
                                  c.domain_id AS SOURCE_DOMAIN_ID, c.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
                                  c.VALID_START_DATE AS SOURCE_VALID_START_DATE, c.VALID_END_DATE AS SOURCE_VALID_END_DATE, c.INVALID_REASON AS SOURCE_INVALID_REASON,
                                  c1.concept_id AS TARGET_CONCEPT_ID, c1.concept_name AS TARGET_CONCEPT_NAME, c1.VOCABULARY_ID AS TARGET_VOCABULARY_ID, c1.domain_id AS TARGET_DOMAIN_ID, c1.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
                                  c1.INVALID_REASON AS TARGET_INVALID_REASON, c1.standard_concept AS TARGET_STANDARD_CONCEPT
                   FROM crisp_omop_2.concept C
                         JOIN crisp_omop_2.concept_relationship CR
                                    ON C.CONCEPT_ID = CR.CONCEPT_ID_1
                                    AND CR.invalid_reason IS NULL
                                    AND lower(cr.relationship_id) = 'maps to'
                          JOIN crisp_omop_2.concept C1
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
        join crisp_apr2021.crisp_covid_correction map on upper(trim(map.corrected_code)) = upper(trim(source_code))
        and source_vocabulary_id = 'LOINC'
        where target_standard_concept = 'S' and corrected_code is not null
""")


# COMMAND ----------

# MAGIC %sql
# MAGIC /* -- testing of the code
# MAGIC   handle this separately
# MAGIC   
# MAGIC   (select observationID, ObservationName, lab_name, corrected_code,
# MAGIC           case when observationID not like '%-%' then corrected_code
# MAGIC           when observationID like '%-%' then observationID 
# MAGIC           end as mapped_code 
# MAGIC           from viewCVLabs cvlab
# MAGIC           left join crisp_apr2021.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
# MAGIC         ) cvl
# MAGIC   ---------------
# MAGIC   (select observationID, ObservationName, lab_name, corrected_code,
# MAGIC           case when observationID not like '%-%' then corrected_code
# MAGIC           when observationID like '%-%' then observationID 
# MAGIC           end as mapped_code 
# MAGIC           from viewCVLabs cvlab
# MAGIC           left join crisp_apr2021.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
# MAGIC         ) cvl
# MAGIC         on upper(source_code) = upper(trim( cvl.mapped_code)) and source_vocabulary_id = 'LOINC'
# MAGIC         where target_standard_concept = 'S' and mapped_code is not null
# MAGIC         
# MAGIC   */
# MAGIC WITH CTE_VOCAB_MAP AS 
# MAGIC        (
# MAGIC                    
# MAGIC           SELECT c.concept_code AS SOURCE_CODE, c.concept_id AS SOURCE_CONCEPT_ID, c.concept_name AS SOURCE_CODE_DESCRIPTION, c.vocabulary_id AS SOURCE_VOCABULARY_ID,
# MAGIC                                   c.domain_id AS SOURCE_DOMAIN_ID, c.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
# MAGIC                                   c.VALID_START_DATE AS SOURCE_VALID_START_DATE, c.VALID_END_DATE AS SOURCE_VALID_END_DATE, c.INVALID_REASON AS SOURCE_INVALID_REASON,
# MAGIC                                   c1.concept_id AS TARGET_CONCEPT_ID, c1.concept_name AS TARGET_CONCEPT_NAME, c1.VOCABULARY_ID AS TARGET_VOCABULARY_ID, c1.domain_id AS TARGET_DOMAIN_ID, c1.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
# MAGIC                                   c1.INVALID_REASON AS TARGET_INVALID_REASON, c1.standard_concept AS TARGET_STANDARD_CONCEPT
# MAGIC                    FROM crisp_omop_2.concept C
# MAGIC                          JOIN crisp_omop_2.concept_relationship CR
# MAGIC                                     ON C.CONCEPT_ID = CR.CONCEPT_ID_1
# MAGIC                                     AND CR.invalid_reason IS NULL
# MAGIC                                     AND lower(cr.relationship_id) = 'maps to'
# MAGIC                           JOIN crisp_omop_2.concept C1
# MAGIC                                     ON CR.CONCEPT_ID_2 = C1.CONCEPT_ID
# MAGIC                                     AND C1.INVALID_REASON IS NULL
# MAGIC         ) 
# MAGIC         SELECT distinct 'Measurement3' as CDM_TBL, 
# MAGIC         map.corrected_code as src_code, 
# MAGIC         'LOINC' as src_vocab_code,
# MAGIC         source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
# MAGIC         target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
# MAGIC         FROM cte_vocab_map
# MAGIC         join crisp_apr2021.crisp_covid_correction map on upper(trim(map.corrected_code)) = upper(trim(source_code))
# MAGIC         and source_vocabulary_id = 'LOINC'
# MAGIC         where target_standard_concept = 'S' and corrected_code is not null

# COMMAND ----------

display(dfXwalk)

# COMMAND ----------

# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

c2o_table_name = "view_c2o_xwalk"
dfXwalk.createOrReplaceTempView(c2o_table_name) 

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from view_c2o_xwalk where cdm_tbl ='Measurement3'

# COMMAND ----------

## some settings to set before reading parquet files
spark.sql("set spark.databricks.delta.autoCompact.enabled = true")
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
spark.sql("set spark.databricks.delta.autoOptimize.optimizeWrite.enabled=true")
spark.sql("set spark.databricks.delta.commitValidation.enabled=false")
#####################################################
## create the table
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="c2o_code_xwalk"

spark.sql(f"""CREATE TABLE if not exists {dbname}.{tablename}( 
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


# Create a view or table
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# persist the data to the table for later access. 
dfXwalk.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/c2o_code_xwalk")


# COMMAND ----------

##code below are test codes 
##can be moved to elsewhere

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct target_domain_id, count(*) cnt 
# MAGIC from crisp_apr2021.c2o_code_xwalk
# MAGIC group by target_domain_id
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.c2o_code_xwalk where cdm_tbl ='Measurement3'
# MAGIC

# COMMAND ----------

## below checks for unmapped LOINC code and use the crisp_apr2021.crisp_covid_correction table to map the unmapped LOINC
##
##

# COMMAND ----------

# MAGIC %sql
# MAGIC /* 178,117,670/ 178,117,670 over 130 mil -> bit over 1/3 of the labs */
# MAGIC /* 535,384,995 total labs */
# MAGIC select count(*) labCnt from (
# MAGIC select distinct * from viewLabs where LoincCode is null ) 
# MAGIC --select count(*) from (
# MAGIC --select distinct * from viewLabs) 

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) labCnt from (
# MAGIC select distinct * from viewLabs where LoincCode is not null) 
# MAGIC ---357,267,325

# COMMAND ----------

# MAGIC %sql 
# MAGIC select distinct observationID from  viewCVLabs  where observationID not like '%-%'

# COMMAND ----------

# MAGIC %sql
# MAGIC /*** viewCVLabs stats ***/
# MAGIC select count(*) labCnt from (
# MAGIC select distinct * from viewCVLabs where observationID not like '%-%' ) 
# MAGIC --select count(*) from (
# MAGIC --select distinct * from viewLabs) 
# MAGIC --from 1,289,720 unmapped
# MAGIC -- now mapped==> 1,029,084
# MAGIC -- still unmapped 260,636

# COMMAND ----------

# MAGIC %sql
# MAGIC /***
# MAGIC if observationID is not like  '%-%' and 
# MAGIC ObservationName matches the lab_name from the covid_ocrrection map then take the mapped_code as LOINC
# MAGIC some entries will have COVID19 instead of the proper LOINC codes
# MAGIC 56 different entries like 
# MAGIC COVID19XPT
# MAGIC ZC19R
# MAGIC XGENECOVID
# MAGIC COVNONPUIIHAG
# MAGIC 2143606589
# MAGIC SARSCoV19VAAA
# MAGIC when it is not mapped to LOINC
# MAGIC ***/
# MAGIC select count(*) mapped_code_cnt 
# MAGIC from 
# MAGIC (
# MAGIC select observationID, ObservationName, lab_name, corrected_code,
# MAGIC case when observationID not like '%-%' then corrected_code
# MAGIC when observationID like '%-%' then observationID 
# MAGIC end as mapped_code 
# MAGIC from viewCVLabs cvlab
# MAGIC left join crisp_apr2021.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
# MAGIC where observationID not like '%-%'
# MAGIC )
# MAGIC where mapped_code is not null
# MAGIC -- distinct 246
# MAGIC --- mapped_code is still null 260636
# MAGIC --- 1,029,084

# COMMAND ----------

dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="corrected_loinc_xwalk"

spark.sql(f"""CREATE TABLE IF NOT EXISTS {dbname}.{tablename}( 
observationID string, 
ObservationName string, 
lab_name string,
corrected_code string,
mapped_code string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/crisp-covid/crisp_apr2021/corrected_loinc_xwalk"
""")

# COMMAND ----------

####### generate the visit type cross walk table
corrected_loinc_xwalk = spark.sql("""
select observationID, ObservationName, lab_name, corrected_code,
case when observationID not like '%-%' then corrected_code
when observationID like '%-%' then observationID 
end as mapped_code 
from viewCVLabs cvlab
left join crisp_apr2021.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
""")

# COMMAND ----------

# Persist the visit cross walktable created from above 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# persist the data to the table for later access. 
corrected_loinc_xwalk.selectExpr("*").write.format("delta").option("mergeSchema", "true").mode("overwrite").save(f"/mnt/crisp-covid/crisp_apr2021/corrected_loinc_xwalk")

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH CTE_VOCAB_MAP AS 
# MAGIC        (
# MAGIC                    
# MAGIC           SELECT c.concept_code AS SOURCE_CODE, c.concept_id AS SOURCE_CONCEPT_ID, c.concept_name AS SOURCE_CODE_DESCRIPTION, c.vocabulary_id AS SOURCE_VOCABULARY_ID,
# MAGIC                                   c.domain_id AS SOURCE_DOMAIN_ID, c.CONCEPT_CLASS_ID AS SOURCE_CONCEPT_CLASS_ID,
# MAGIC                                   c.VALID_START_DATE AS SOURCE_VALID_START_DATE, c.VALID_END_DATE AS SOURCE_VALID_END_DATE, c.INVALID_REASON AS SOURCE_INVALID_REASON,
# MAGIC                                   c1.concept_id AS TARGET_CONCEPT_ID, c1.concept_name AS TARGET_CONCEPT_NAME, c1.VOCABULARY_ID AS TARGET_VOCABULARY_ID, c1.domain_id AS TARGET_DOMAIN_ID, c1.concept_class_id AS TARGET_CONCEPT_CLASS_ID,
# MAGIC                                   c1.INVALID_REASON AS TARGET_INVALID_REASON, c1.standard_concept AS TARGET_STANDARD_CONCEPT
# MAGIC                    FROM crisp_omop_2.concept C
# MAGIC                          JOIN crisp_omop_2.concept_relationship CR
# MAGIC                                     ON C.CONCEPT_ID = CR.CONCEPT_ID_1
# MAGIC                                     AND CR.invalid_reason IS NULL
# MAGIC                                     AND lower(cr.relationship_id) = 'maps to'
# MAGIC                           JOIN crisp_omop_2.concept C1
# MAGIC                                     ON CR.CONCEPT_ID_2 = C1.CONCEPT_ID
# MAGIC                                     AND C1.INVALID_REASON IS NULL
# MAGIC         )   
# MAGIC         SELECT distinct 'Measurement2' as CDM_TBL, 
# MAGIC         cvl.mapped_code as src_code, 
# MAGIC         'LOINC' as src_vocab_code,
# MAGIC         source_code, source_concept_id, source_code_description, source_vocabulary_id, source_domain_id,
# MAGIC         target_concept_id, target_concept_name, target_vocabulary_id, target_domain_id, target_concept_class_id
# MAGIC         FROM cte_vocab_map
# MAGIC         join --viewCVLabs l 
# MAGIC         (select observationID, ObservationName, lab_name, corrected_code,
# MAGIC           case when observationID not like '%-%' then corrected_code
# MAGIC           when observationID like '%-%' then observationID 
# MAGIC           end as mapped_code 
# MAGIC           from viewCVLabs cvlab
# MAGIC           left join crisp_apr2021.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
# MAGIC         ) cvl
# MAGIC         on upper(source_code) = upper(trim( cvl.mapped_code)) and source_vocabulary_id = 'LOINC'
# MAGIC         where target_standard_concept = 'S' and mapped_code is not null

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_omop_2.vocabulary where vocabulary_id='None'

# COMMAND ----------

