# Databricks notebook source
### process condition from diagnosis/procedures/labs/covid labs
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

dfPatient = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/Patient_File')
dfVisit = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientVisits_output_masked_File')
dfDiagnosis = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientDiagnosisVisits_output_masked_File')
dfProc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientProcedureVisits_output_masked_File')
dfLabs = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/All_Lab_observations_File')
dfCVLabs = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/NEDSS_Test_Output_File')
dfVacc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/covid19_vaccinationss_File')

dfPatient.distinct()
dfVisit.distinct()
dfDiagnosis.distinct()
dfProc.distinct()
dfLabs.distinct()
dfCVLabs.distinct()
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

#Read the contents of the patient parquet file into a dataframe
dfPatient = dfPatient.withColumn("loc_id0", F.concat_ws("-", "patient_zip", "census_block", "census_geoid"))

dfDiagnosis = dfDiagnosis.withColumn("dx_code", F.concat(dfDiagnosis.Diagnosis.substr(1,3), lit('.'), dfDiagnosis.Diagnosis.substr(4, 10)))
dfDiagnosis = dfDiagnosis.withColumn("mapped_vocabulary_id", lit("ICD10CM"))
dfProc = dfProc.withColumn("mapped_vocabulary_id", lit("ICD10PCS"))

dfVisit = dfVisit.withColumn( "admitdt_date", to_date(dfVisit['admitdt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_start_date", to_date(dfVisit['admitdt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_start_datetime", to_timestamp(dfVisit['admitdt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_end_date", to_date(dfVisit['dischargedt'], 'MM/dd/yyyy'))
dfVisit = dfVisit.withColumn( "visit_end_datetime", to_timestamp(dfVisit['dischargedt'], 'MM/dd/yyyy'))

dfLabs.dropDuplicates()
###incoming data format: 2020-06-24T17:20:51.000+0000 incoming data pattern
ts_pattern ="YYYY-MM-DD HH:mm:ss.SSS"
dfLabs = dfLabs.withColumn("mapped_vocabulary_id", lit("LOINC"))
dfLabs = dfLabs.withColumn("lab_date", to_date(dfLabs['DateIssued'], 'YYYY-MM-DD'))
dfLabs = dfLabs.withColumn("time", date_format(dfLabs['DateIssued'], 'HH:mm:ss'))
dfLabs = dfLabs.withColumn("lab_id", F.concat_ws("-", "Research_Patient_Key", "VisitsID_Reference_Key", "partitionDate", "ObservationNumber", "source_Reference_Key", "Parent_ID_Identifer", "Parent_description", "LoincCode", "Status", "AbnormalFlag", "DateIssued","Method", "ValueConcept", "ValueDateTime","ValueString", "ValueQuantity", "ValueQuantityUnits", "Loinc_Desc"))

dfCVLabs.dropDuplicates()
dfCVLabs=dfCVLabs.withColumn("mapped_vocabulary_id", lit("LOINC"))
dfCVLabs = dfCVLabs.withColumn("lab_id", F.concat_ws("-", "Research_Patient_Key", "SourceCaretAccessionNumber", "OrderID", "observationID", "ObservationName", "processed_datetime", "order_date", "specimen_collection_date", "result_date", "OBX_5_1_Result", "OBX_5_2_Result", "calculated_test_result", "ordering_physician", "ordering_facility" ))
##### use specimen_collection_date to extract measurement time
dfCVLabs = dfCVLabs.withColumn("specimen_collection_time", date_format(dfCVLabs['specimen_collection_date'], 'HH:mm:ss'))
###dfCVLabs  order_date pattern = 2020-05-27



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
# MAGIC /****Currently there are 36 rows of qualitative results strings. If we have more with every updated of the datasets than we need to update this table in order to find the corresonding concept_ids ****/
# MAGIC select distinct 'AbnormalFlag' as column_name, AbnormalFlag as qualitative_result, 0 as concept_id 
# MAGIC from viewLabs
# MAGIC union 
# MAGIC select distinct 'calculated_test_result' as column_name, calculated_test_result as qualitative_result, 0 as concept_id 
# MAGIC from viewCVLabs

# COMMAND ----------

dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)

# COMMAND ----------

#### measurement table  
####1.create measurement table so that we can save the data for dqd
####
###path="crisp-covid/{}".format(dbname)
tablename="measurement"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  measurement_id bigint,
  person_id	int,
  measurement_concept_id int,
  measurement_date date,
  measurement_datetime timestamp,
  measurement_time string,
  measurement_type_concept_id int,
  operator_concept_id int,
  value_as_number float,
  value_as_concept_id int,
  unit_concept_id int,
  range_low float,
  range_high float,
  provider_id int,
  visit_occurrence_id int,
  visit_detail_id int,
  measurement_source_value string,
  measurement_source_concept_id int,
  unit_source_value string,
  value_source_value string,
  target_concept_name string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from 
# MAGIC (
# MAGIC select distinct l.valueQuantityUnits, unit.src_code
# MAGIC ---l.valueQuantityUnits, unit.src_code, unit.target_concept_id 
# MAGIC from viewLabs l
# MAGIC left join crisp_omop_3.unit_of_measure_xwalk unit on trim(l.ValueQuantityUnits) = trim(unit.src_code)
# MAGIC where unit.src_code is null
# MAGIC )
# MAGIC ----1157 units were not mappable : 1157  before 1087
# MAGIC /*
# MAGIC APS IgA
# MAGIC null
# MAGIC �g/dL
# MAGIC MM
# MAGIC {%Hb}
# MAGIC S.D.
# MAGIC cu. mm
# MAGIC null
# MAGIC yrs
# MAGIC */

# COMMAND ----------

# MAGIC %sql 
# MAGIC select distinct l.valueQuantityUnits, unit.src_code
# MAGIC from viewLabs l
# MAGIC left join crisp_omop_3.unit_of_measure_xwalk unit on trim(l.ValueQuantityUnits) = trim(unit.src_code)
# MAGIC where unit.src_code is null

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from crisp_apr2021.unit_of_measure_xwalk 

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from crisp_apr2021.unit_of_measure_xwalk 

# COMMAND ----------

# MAGIC %sql 
# MAGIC select * from crisp_omop_3.qualitative_result_crosswalk

# COMMAND ----------

# MAGIC %sql 
# MAGIC Select count(*) from viewLabs where status ='final' -- preliminary/corrected/final
# MAGIC ---533,249,782

# COMMAND ----------

# MAGIC %sql
# MAGIC /****   select measurement from the lab data ******/
# MAGIC --select count(*) from
# MAGIC --(
# MAGIC select distinct 
# MAGIC ------------generated id based on the each row of measurement data
# MAGIC l.lab_id,
# MAGIC md5(concat(lab_id, coalesce(unit.target_concept_id, ' '))) as hashed_id, 
# MAGIC cast(conv(substr(md5(concat(lab_id, coalesce(unit.target_concept_id, v.visit_occurrence_id))), 1, 15), 16, 10) as bigint) & 2251799813685247 as measurement_id,
# MAGIC p.person_id,
# MAGIC xw.target_concept_id as measurement_concept_id,
# MAGIC cast( DateIssued as date ) as measurement_date,
# MAGIC cast( DateIssued as timestamp) as measurement_datetime,
# MAGIC l.time as measurement_time,
# MAGIC 32817 as measurement_type_concept_id,
# MAGIC         CAST(null as int) as operator_concept_id,
# MAGIC CAST(ValueQuantity as float ) as value_as_number, --result_num
# MAGIC         CAST(qxw.concept_id as int) as value_as_concept_id,---categorical value , qualitative_labresult concept_id
# MAGIC         COALESCE(unit.target_concept_id, 0 ) as unit_concept_id, ---mapped value of the ValueQuantityUnits
# MAGIC         CAST(null as float) as range_low,
# MAGIC         CAST(null as float) as range_high,
# MAGIC         CAST(null as int) AS provider_id,
# MAGIC  v.visit_occurrence_id,
# MAGIC  0 as  visit_detail_id,
# MAGIC  concat(l.LoincCode, '|', l.Loinc_Desc, '|', l.AbnormalFlag )  as measurement_source_value,
# MAGIC  xw.source_concept_id as measurement_source_concept_id,
# MAGIC  l.ValueQuantityUnits as unit_source_value,
# MAGIC  l.ValueQuantity as  value_source_value,
# MAGIC  xw.target_concept_name
# MAGIC from viewLabs l
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on l.LoincCode = xw.src_code and l.mapped_vocabulary_id = xw.src_vocab_code --do join, only add labs with LOINC code
# MAGIC   join crisp_apr2021.person p on l.Research_Patient_Key = p.person_id
# MAGIC   join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = l.VisitsID_Reference_Key and v.person_id = l.Research_Patient_Key 
# MAGIC   -- if person_id join is dropped then the count goes to back up to 145,748,624, if person_id join is added the count goes to 115
# MAGIC   left join crisp_omop_3.qualitative_result_crosswalk qxw on qxw.column_name = 'AbnormalFlag' and qxw.qualitative_result = l.AbnormalFlag
# MAGIC   left join crisp_apr2021.unit_of_measure_xwalk unit on trim(l.ValueQuantityUnits) = trim(unit.src_code)
# MAGIC   where xw.target_domain_id ='Measurement' and xw.src_vocab_code = 'LOINC' and l.status = 'final' and  VisitsID_Reference_Key is not null and LoincCode is not null 
# MAGIC --) f
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC --test the counts with views
# MAGIC select count(distinct(a.Research_Patient_Key)) 
# MAGIC from viewLabs a
# MAGIC inner join viewPatient b on a.Research_Patient_Key = b.Research_Patient_Key
# MAGIC inner join viewVisit c on a.Research_Patient_Key = c.Research_Patient_Key
# MAGIC --1,206,165

# COMMAND ----------

# MAGIC %sql
# MAGIC -- check the counts again with person table and visit table
# MAGIC select count(distinct(a.Research_Patient_Key)) 
# MAGIC from viewLabs a
# MAGIC inner join crisp_apr2021.person b on a.Research_Patient_Key = b.person_id --b.Research_Patient_Key
# MAGIC inner join crisp_apr2021.visit_occurrence c on a.Research_Patient_Key = c.person_id
# MAGIC --1,206,165

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*)
# MAGIC from viewLabs l 
# MAGIC join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = l.VisitsID_Reference_Key ---and v.person_id = l.Research_Patient_Key --151 count
# MAGIC join crisp_apr2021.person p on p.person_id = l.Research_Patient_Key --and on person_id --535,896,698----535,896,698 count
# MAGIC -- without match on person_id count =245,920,492

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*)
# MAGIC from viewLabs l 
# MAGIC join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = l.VisitsID_Reference_Key and v.person_id = l.Research_Patient_Key --151 count
# MAGIC

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(distinct LoincCode) from viewLabs
# MAGIC --9755
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC ---select * from viewLabs where Research_Patient_Key = 30697277
# MAGIC select count(*) from 
# MAGIC --(select * from viewLabs where VisitsID_Reference_Key is not null)
# MAGIC (select * from viewLabs where VisitsID_Reference_Key is null) --null counts 303,624,494
# MAGIC ---232,272,204 -- is not null
# MAGIC ---303,624,494 -- is null 

# COMMAND ----------

dfLabs.select('lab_id').count()
## total labs 535,896,698

# COMMAND ----------

dfMeasurement1 = spark.sql("""
select distinct 
l.lab_id,
md5(concat(lab_id, coalesce(unit.target_concept_id, ' '))) as hashed_id, 
cast(conv(substr(md5(concat(lab_id, coalesce(unit.target_concept_id, v.visit_occurrence_id))), 1, 15), 16, 10) as bigint) & 2251799813685247 as measurement_id,
p.person_id,
xw.target_concept_id as measurement_concept_id,
cast( DateIssued as date ) as measurement_date,
cast( DateIssued as timestamp) as measurement_datetime,
l.time as measurement_time,
32817 as measurement_type_concept_id,
        CAST(null as int) as operator_concept_id,
CAST(ValueQuantity as float ) as value_as_number,
        CAST(qxw.concept_id as int) as value_as_concept_id,
        COALESCE(unit.target_concept_id, 0 ) as unit_concept_id, 
        CAST(null as float) as range_low,
        CAST(null as float) as range_high,
        CAST(null as int) AS provider_id,
 v.visit_occurrence_id,
 0 as  visit_detail_id,
 concat(l.LoincCode, '|', l.Loinc_Desc,  '|', l.AbnormalFlag )  as measurement_source_value,
 xw.source_concept_id as measurement_source_concept_id,
 l.ValueQuantityUnits as unit_source_value,
 l.ValueQuantity as  value_source_value,
  xw.target_concept_name
from viewLabs l
  join crisp_apr2021.c2o_code_xwalk xw on l.LoincCode = xw.src_code and l.mapped_vocabulary_id = xw.src_vocab_code
  join  crisp_apr2021.person p on l.Research_Patient_Key = p.person_id
  join  crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = l.VisitsID_Reference_Key and v.person_id = l.Research_Patient_Key
  left join crisp_omop_3.qualitative_result_crosswalk qxw on qxw.column_name = 'AbnormalFlag' and qxw.qualitative_result = l.AbnormalFlag
  left join crisp_apr2021.unit_of_measure_xwalk unit on trim(l.ValueQuantityUnits) = trim(unit.src_code)
  where xw.target_domain_id ='Measurement' and xw.src_vocab_code = 'LOINC' and l.status = 'final' and  VisitsID_Reference_Key is not null and LoincCode is not null 

""")

# COMMAND ----------

# Create a view or table to check for duplicates 
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

table_measurement1 = "view_measurement1"
dfMeasurement1.createOrReplaceTempView(table_measurement1) 

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) from view_measurement1
# MAGIC /*** count: 94,085,957 ***/
# MAGIC /*** count goes down to 104 due to person_id not matching on labs data with Research_Patient_Key ***/
# MAGIC

# COMMAND ----------

dfLabs.select('lab_id').count()
### 535,896,698
### 535896698

# COMMAND ----------

# MAGIC %sql 
# MAGIC --114
# MAGIC select count(*) from viewLabs l
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on l.LoincCode = xw.src_code and l.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   --382530275
# MAGIC   join crisp_apr2021.person p on l.Research_Patient_Key = p.person_id
# MAGIC   --382530267
# MAGIC   join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = l.VisitsID_Reference_Key and v.person_id = l.Research_Patient_Key
# MAGIC   --left join crisp_apr2021.qualitative_result_crosswalk qxw on qxw.column_name = 'AbnormalFlag' and qxw.qualitative_result = l.AbnormalFlag
# MAGIC   --left join crisp_apr2021.unit_of_measure_xwalk unit on trim(l.ValueQuantityUnits) = trim(unit.src_code)
# MAGIC   --where xw.target_domain_id ='Measurement' and xw.src_vocab_code = 'LOINC' and l.status = 'final' and  VisitsID_Reference_Key is not null and LoincCode is not null 

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) from 
# MAGIC (
# MAGIC select l.Research_Patient_Key, l.VisitsID_Reference_Key, v.visit_occurrence_id, v.person_id
# MAGIC from viewLabs l
# MAGIC join crisp_apr2021.visit_occurrence v on v.visit_occurrence_id = l.VisitsID_Reference_Key and v.person_id = l.Research_Patient_Key
# MAGIC )x --visitisid_reference_key = 245,920,492  
# MAGIC --adding match on the person id from the lab data, the count goes down to 151 measurement

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(distinct VisitsID_Reference_Key) from viewLabs ---3,077,174

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(distinct Research_Patient_Key) from viewLabs ---3,412,498

# COMMAND ----------

# MAGIC %sql 
# MAGIC select count(*) from 
# MAGIC (
# MAGIC select l.Research_Patient_Key, l.VisitsID_Reference_Key, v.visit_occurrence_id, v.person_id
# MAGIC from viewLabs l
# MAGIC join VisitsID_Reference_Key v on v.visit_occurrence_id = l.VisitsID_Reference_Key and v.person_id = l.Research_Patient_Key
# MAGIC join crisp_apr2021.person p on l.Research_Patient_Key = p.person_id

# COMMAND ----------

#### End testing here with the issues found in the new CRISP dataset
#### begin cvLabs data processing


# COMMAND ----------

###
### Check for uniqueness of each row we are persisting. The following query should not return any rows. 
###
dfTestDups = spark.sql("""
select distinct  
measurement_id,
person_id,
  measurement_concept_id,
  measurement_date,
  measurement_datetime,
  measurement_time,
  measurement_type_concept_id,
  operator_concept_id,
  value_as_number,
  value_as_concept_id,
  unit_concept_id,
  range_low,
  range_high,
  provider_id,
  visit_occurrence_id,
  visit_detail_id,
  measurement_source_value,
  measurement_source_concept_id,
  unit_source_value,
  value_source_value, 
  target_concept_name,
  count(*) cnt
from view_measurement1
group by 
  measurement_id,
  person_id,
  measurement_concept_id,
  measurement_date,
  measurement_datetime,
  measurement_time,
  measurement_type_concept_id,
  operator_concept_id,
  value_as_number,
  value_as_concept_id,
  unit_concept_id,
  range_low,
  range_high,
  provider_id,
  visit_occurrence_id,
  visit_detail_id,
  measurement_source_value,
  measurement_source_concept_id,
  unit_source_value,
  value_source_value,
  target_concept_name
 having cnt >1
""")

# COMMAND ----------

display(dfTestDups)

# COMMAND ----------

# MAGIC %sql
# MAGIC Select * from viewCVLabs

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct
# MAGIC cvl.lab_id, 
# MAGIC md5(cvl.lab_id) as hashed_id, 
# MAGIC cast(conv(substr(md5(concat(cvl.lab_id, v.visit_occurrence_id)), 1, 15), 16, 10) as bigint) & 2251799813685247 as measurement_id,
# MAGIC p.person_id,
# MAGIC xw.target_concept_id as measurement_concept_id,
# MAGIC cast( cvl.specimen_collection_date as date ) as measurement_date,
# MAGIC cast( cvl.specimen_collection_date as timestamp) as measurement_datetime,
# MAGIC cvl.specimen_collection_time as measurement_time,
# MAGIC 32817 as measurement_type_concept_id,
# MAGIC     CAST(null as int) as operator_concept_id,
# MAGIC     CAST(null as float ) as value_as_number,
# MAGIC         CAST(qxw.concept_id as int) as value_as_concept_id,
# MAGIC         CAST(null as int) as unit_concept_id, 
# MAGIC         CAST(null as float) as range_low,
# MAGIC         CAST(null as float) as range_high,
# MAGIC         CAST(null as int) AS provider_id,
# MAGIC  v.visit_occurrence_id,
# MAGIC  0 as  visit_detail_id,
# MAGIC -- concat(cvl.observationID, '|','ObservationName:', cvl.ObservationName,  '|',"result:", cvl.calculated_test_result )  as measurement_source_value,
# MAGIC -- concat(cvl.observationID, '|','ObservationName:', cvl.ObservationName,  '|',"result:", cvl.calculated_test_result )  as measurement_source_value,
# MAGIC  xw.source_concept_id as measurement_source_concept_id,
# MAGIC  CAST(null as string) as unit_source_value,
# MAGIC  cvl.calculated_test_result as  value_source_value,
# MAGIC  xw.target_concept_name
# MAGIC from ---viewCVLabs cvl
# MAGIC (select observationID, ObservationName, lab_name, corrected_code,
# MAGIC           case when observationID not like '%-%' then corrected_code
# MAGIC           when observationID like '%-%' then observationID 
# MAGIC           end as mapped_code 
# MAGIC           from viewCVLabs cvlab
# MAGIC           left join crisp_apr2021.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
# MAGIC  ) cvl  
# MAGIC  -- join crisp_apr2021.c2o_code_xwalk xw on cvl.observationID = xw.src_code and cvl.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC  join crisp_apr2021.c2o_code_xwalk xw on upper(trim(cvl.mapped_code) = upper(trim(xw.src_code) and cvl.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   join  crisp_apr2021.person p on cvl.Research_Patient_Key = p.person_id
# MAGIC   join  crisp_apr2021.visit_occurrence v on v.person_id = cvl.Research_Patient_Key and cvl.order_date = v.visit_start_date
# MAGIC   left join crisp_omop_3.qualitative_result_crosswalk qxw on qxw.column_name = 'calculated_test_result' and qxw.qualitative_result = cvl.calculated_test_result
# MAGIC   where xw.target_domain_id ='Measurement' and xw.src_vocab_code = 'LOINC' and  cvl.order_date is not null and calculated_test_result is not null 
# MAGIC   and mapped_code is not null
# MAGIC   --and cvl.observationID like '%-%'
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC --check counts 
# MAGIC select count(*) from 
# MAGIC (
# MAGIC select distinct
# MAGIC cvl.lab_id, 
# MAGIC md5(cvl.lab_id) as hashed_id, 
# MAGIC cast(conv(substr(md5(concat(cvl.lab_id, v.visit_occurrence_id)), 1, 15), 16, 10) as bigint) & 2251799813685247 as measurement_id,
# MAGIC p.person_id,
# MAGIC xw.target_concept_id as measurement_concept_id,
# MAGIC cast( cvl.specimen_collection_date as date ) as measurement_date,
# MAGIC cast( cvl.specimen_collection_date as timestamp) as measurement_datetime,
# MAGIC cvl.specimen_collection_time as measurement_time,
# MAGIC 32817 as measurement_type_concept_id,
# MAGIC     CAST(null as int) as operator_concept_id,
# MAGIC     CAST(null as float ) as value_as_number,
# MAGIC         CAST(qxw.concept_id as int) as value_as_concept_id,
# MAGIC         CAST(null as int) as unit_concept_id, 
# MAGIC         CAST(null as float) as range_low,
# MAGIC         CAST(null as float) as range_high,
# MAGIC         CAST(null as int) AS provider_id,
# MAGIC  v.visit_occurrence_id,
# MAGIC  0 as  visit_detail_id,
# MAGIC  concat(cvl.observationID, '|','ObservationName:', cvl.ObservationName,  '|',"result:", cvl.calculated_test_result )  as measurement_source_value,
# MAGIC  xw.source_concept_id as measurement_source_concept_id,
# MAGIC  CAST(null as string) as unit_source_value,
# MAGIC  cvl.calculated_test_result as  value_source_value,
# MAGIC  xw.target_concept_name
# MAGIC from viewCVLabs cvl
# MAGIC   join crisp_apr2021.c2o_code_xwalk xw on cvl.observationID = xw.src_code and cvl.mapped_vocabulary_id = xw.src_vocab_code
# MAGIC   join  crisp_apr2021.person p on cvl.Research_Patient_Key = p.person_id
# MAGIC   join  crisp_apr2021.visit_occurrence v on v.person_id = cvl.Research_Patient_Key and cvl.order_date = v.visit_start_date
# MAGIC   left join crisp_omop_3.qualitative_result_crosswalk qxw on qxw.column_name = 'calculated_test_result' and qxw.qualitative_result = cvl.calculated_test_result
# MAGIC   where xw.target_domain_id ='Measurement' and xw.src_vocab_code = 'LOINC' and  cvl.order_date is not null and calculated_test_result is not null and cvl.observationID like '%-%'
# MAGIC )

# COMMAND ----------

dfMeasurement2 = spark.sql("""
select distinct
cvl.lab_id, 
md5(cvl.lab_id) as hashed_id, 
cast(conv(substr(md5(concat(cvl.lab_id, coalesce(v.visit_occurrence_id, ' '))), 1, 15), 16, 10) as bigint) & 2251799813685247 as measurement_id,
p.person_id,
xw.target_concept_id as measurement_concept_id,
cast( cvl.specimen_collection_date as date ) as measurement_date,
cast( cvl.specimen_collection_date as timestamp) as measurement_datetime,
cvl.specimen_collection_time as measurement_time,
32817 as measurement_type_concept_id,
    CAST(null as int) as operator_concept_id,
    CAST(null as float ) as value_as_number,
        CAST(qxw.concept_id as int) as value_as_concept_id,
        CAST(null as int) as unit_concept_id, 
        CAST(null as float) as range_low,
        CAST(null as float) as range_high,
        CAST(null as int) AS provider_id,
        v.visit_occurrence_id,
 0 as  visit_detail_id,
 concat(cvl.observationID, '|','ObservationName:', cvl.ObservationName,  '|',"result:", cvl.calculated_test_result )  as measurement_source_value,
 xw.source_concept_id as measurement_source_concept_id,
 CAST(null as string) as unit_source_value,
 cvl.calculated_test_result as  value_source_value,
 xw.target_concept_name
from viewCVLabs cvl
(select observationID, ObservationName, lab_name, corrected_code,
          case when observationID not like '%-%' then corrected_code
          when observationID like '%-%' then observationID 
          end as mapped_code 
          from viewCVLabs cvlab
          left join crisp_apr2021.crisp_covid_correction map on cvlab.ObservationName = map.lab_name
        ) cvl
        on upper(source_code) = upper(trim( cvl.mapped_code)) and source_vocabulary_id = 'LOINC'
        where target_standard_concept = 'S' and mapped_code is not null
        



  join crisp_apr2021.c2o_code_xwalk xw on cvl.observationID = xw.src_code and cvl.mapped_vocabulary_id = xw.src_vocab_code
  join  crisp_apr2021.person p on cvl.Research_Patient_Key = p.person_id
  join  crisp_apr2021.visit_occurrence v on v.person_id = cvl.Research_Patient_Key and cvl.order_date = v.visit_start_date
  left join crisp_omop_3.qualitative_result_crosswalk qxw on qxw.column_name = 'calculated_test_result' and qxw.qualitative_result = cvl.calculated_test_result
  where xw.target_domain_id ='Measurement' and xw.src_vocab_code = 'LOINC' and  cvl.order_date is not null and calculated_test_result is not null and cvl.observationID like '%-%'

""")
