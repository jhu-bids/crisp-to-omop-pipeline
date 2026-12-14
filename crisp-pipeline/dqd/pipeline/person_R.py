# Databricks notebook source
dbutils.fs.ls('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/Patient_File')

# COMMAND ----------


spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")

# COMMAND ----------

#Read the contents of the patient parquet file into a dataframe
dfPatient = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/Patient_File')
dfEnc = spark.read.parquet('/mnt/crisp-covid/sftp/JHU_Full_Load_04_26_Parquet/PatientVisits_output_masked_File')

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.functions import sha2, concat_ws

dfPatient = dfPatient.withColumn("loc_id0", F.concat_ws("-", "patient_zip", "census_block", "census_geoid"))

display(dfPatient)

# COMMAND ----------

dfPatient.select('loc_id0').count()
--2455958
dfPatient.createOrReplaceTempView('viewPatient')


# COMMAND ----------

##row_number() over( partition by patient_zip, Census_Block, Census_Geoid order by patient_zip, Census_Block, Census_Geoid )
##md5(loc_id0) as location_id
###cast(conv(substr(md5(F.concat_ws("-", "patient_zip", "census_block", "census_geoid")), 1, 16), 16, 10) as bigint) &  18446744073709551615 as  location_id
###-- 2251799813685247 = ((1 << 51) - 1) - bitwise AND gives you the first 51 bits
dfloc = spark.sql("""
select 
cast(conv(substr(md5(loc_id0), 1, 15), 16, 10) as bigint) & 2251799813685247 as location_id,
null as address_1, 
null as address_2, 
null as city,
null as state,
patient_zip as zip,
null as county,
loc_id0 as location_source_value
from 
  viewPatient
""")

# COMMAND ----------

display(dfloc)
dfloc.createOrReplaceTempView("viewLocation")
dfloc.show()

# COMMAND ----------

###dfloc.write.format("delta").partitionBy("location_id").save("/mnt/crisp-covid/crisp_omop_2/location")
###tblproperties(delta.autoOptimize.optimizeWrite=true)
spark.sql("set spark.databricks.delta.autoCompact.enabled = true")
spark.sql("set spark.databricks.delta.autoOptimize.optimizeWrite=true")
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
spark.sql("SET spark.databricks.delta.overwriteSchema=true") 
spark.sql("set spark.databricks.delta.commitValidation.enabled=false")

#dfloc.write.format("delta").mode("overwrite").save("/mnt/crisp-covid/crisp_omop_2/location") 
#dfloc.write.format("delta").mode("overwrite").save("/mnt/crisp-covid/crisp_omop_2/location") 
#####################################################
###
### use dbname= "crisp_omop_3"
### tablename location
###
#####################################################
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="location"

spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )
#dfloc.write.format("delta") \
#  .mode("overwrite") \
#  .option("overwriteSchema", "true") \
#  .partitionBy("location_id") \
#  .option("path", "/mnt/crisp-covid/crisp_omop_2") \
#  .saveAsTable("location") # External table

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
  location_id long, 
  address_1 string, 
  address_2 string,
  city string,
  state string,
  zip string,
  county string, 
  location_source_value string
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")



# COMMAND ----------

## persist the data to location table
dfloc.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/crisp_apr2021/location")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.location

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct Research_Patient_Key as person_id,
# MAGIC case when trim(gender) in ('Female', 'F', 'f', 'FEMALE', 'w') then 8532
# MAGIC when trim(gender) in ('M','m', 'Male', 'MALE') then 8507
# MAGIC else 0
# MAGIC end gender_concept_id,
# MAGIC cast(substr(DOB, 4, 4) as INT)  as year_birth ,
# MAGIC cast(substr(DOB, 1, 2) as  INT) as month_of_birth ,
# MAGIC 0 as day_of_birth,
# MAGIC CAST('0' AS timestamp) as birth_datetime,
# MAGIC case when race ='WHITE' THEN 8527
# MAGIC   when race = 'BLACK OR AFRICAN AMERICAN' THEN 8516 
# MAGIC   when race = 'AMERICAN INDIAN OR ALASKAN NATIVE' THEN 8657 
# MAGIC   when race = 'ASIAN' THEN 8515
# MAGIC   when race = 'NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' THEN 8557
# MAGIC   when race = 'TWO OR MORE RACES' THEN 44811569
# MAGIC   when race = 'OTHER' THEN 45878142
# MAGIC   else 0
# MAGIC end as race_concept_id ,
# MAGIC CASE when ethnicity ='HISPANIC' then 38003563
# MAGIC   when ethnicity ='NOT HISPANIC' then 38003564
# MAGIC   else 0 end as  ethnicity_concept_id ,
# MAGIC l.location_id as location_id ,
# MAGIC 0 as  provider_id ,
# MAGIC 0 as care_site_id ,
# MAGIC '0' as  person_source_value ,
# MAGIC gender as  gender_source_value ,
# MAGIC 0 as  gender_source_concept_id ,
# MAGIC race as race_source_value ,
# MAGIC 0  race_source_concept_id ,
# MAGIC ethnicity as  ethnicity_source_value,
# MAGIC 0 as ethnicity_source_concept_id 
# MAGIC from viewPatient p
# MAGIC left join viewLocation l 
# MAGIC on l.zip = p.patient_zip and p.loc_id0 = l.location_source_value
# MAGIC

# COMMAND ----------

###44811569 Other Mixed background - ethnic category 2001 census
#### select patient and location data into df1
####
### create or replace the the table for person
### select the person data in df1
### persist the data 
### 
df1 = spark.sql("""
select distinct Research_Patient_Key as person_id,
case when trim(gender) in ('Female', 'F', 'f', 'FEMALE', 'w') then 8532
when trim(gender) in ('M','m', 'Male', 'MALE') then 8507
else 0
end gender_concept_id,
cast(substr(DOB, 4, 4) as INT)  as year_birth ,
cast(substr(DOB, 1, 2) as  INT) as month_of_birth ,
0 as day_of_birth,
CAST('0' AS timestamp) as birth_datetime,
case when race ='WHITE' THEN 8527
  when race = 'BLACK OR AFRICAN AMERICAN' THEN 8516 
  when race = 'AMERICAN INDIAN OR ALASKAN NATIVE' THEN 8657 
  when race = 'ASIAN' THEN 8515
  when race = 'NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER' THEN 8557
  when race = 'TWO OR MORE RACES' THEN 44811569
  when race = 'OTHER' THEN 45878142
  else 0
end as race_concept_id ,
CASE when ethnicity ='HISPANIC' then 38003563
  when ethnicity ='NOT HISPANIC' then 38003564
  else 0 end as  ethnicity_concept_id ,
l.location_id as location_id ,
0 as  provider_id ,
0 as care_site_id ,
'0' as  person_source_value ,
gender as  gender_source_value ,
0 as  gender_source_concept_id ,
race as race_source_value ,
0  race_source_concept_id ,
ethnicity as  ethnicity_source_value,
0 as ethnicity_source_concept_id 
from viewPatient p
left join viewLocation l 
on l.zip = p.patient_zip and p.loc_id0 = l.location_source_value
""")

# COMMAND ----------

display(df1)

# COMMAND ----------

###dfloc.write.format("delta").partitionBy("location_id").save("/mnt/crisp-covid/crisp_omop_2/location")
###tblproperties(delta.autoOptimize.optimizeWrite=true)
spark.sql("set spark.databricks.delta.autoCompact.enabled = true")
spark.sql("set spark.databricks.delta.autoOptimize.optimizeWrite=true")
spark.sql("SET spark.databricks.delta.formatCheck.enabled=false")
spark.sql("SET spark.databricks.delta.overwriteSchema=true") 
spark.sql("set spark.databricks.delta.commitValidation.enabled=false")

#dfloc.write.format("delta").mode("overwrite").save("/mnt/crisp-covid/crisp_omop_2/location") 
#dfloc.write.format("delta").mode("overwrite").save("/mnt/crisp-covid/crisp_omop_2/location") 
#####################################################
###
### create the table for person
### use dbname= "crisp_apr2021"
### tablename Person
###
#####################################################
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="person"
## db is already created
###spark.sql("""create database if not exists {0} location '/mnt/{1}'""".format(dbname,path) )

## had to use long type for location id
## location2 table has bigint for location_id
spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename}( 
 person_id	   int, 
gender_concept_id	int,   
year_of_birth int, 	  
month_of_birth int, 	  
day_of_birth int,   
birth_datetime timestamp,  
race_concept_id	int,		 
ethnicity_concept_id int,	  
location_id	long, 	 
provider_id	int,		 
care_site_id int, 		 
person_source_value	string, 
gender_source_value string, 
gender_source_concept_id int, 		 
race_source_value string, 
race_source_concept_id int,	 
ethnicity_source_value string, 
ethnicity_source_concept_id	int
)  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")



# COMMAND ----------

### save patient data to the table with location ids
#df.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/<dbname>/<tableName>")
##persist person data 
##
df1.selectExpr("*","current_timestamp() as run_timeStamp").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/crisp_apr2021/person")


# COMMAND ----------

# MAGIC %sql 
# MAGIC select gender, count(*)
# MAGIC from 
# MAGIC (
# MAGIC select case when gender_concept_id = 8532 then 'Female'
# MAGIC when gender_concept_id = 8507 then 'Male'
# MAGIC else 'Unknown' 
# MAGIC end as gender from crisp_apr2021.person 
# MAGIC ) a
# MAGIC group by gender

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from viewPatient
# MAGIC --3,444,847 apr 2020
# MAGIC --apr 2021

# COMMAND ----------

# MAGIC %sql
# MAGIC --- test code, can remove later
# MAGIC -----select distinct gender, count(*) from viewPatient group by gender
# MAGIC ---- Female F, f, FEMALE, w
# MAGIC
# MAGIC select distinct 
# MAGIC gender_concept_id,
# MAGIC case when gender_concept_id = 8532 then 'Female'
# MAGIC when gender_concept_id = 8507 then 'Male'
# MAGIC else 'Unknown gender'
# MAGIC end gender_name, 
# MAGIC count(*)
# MAGIC FROM crisp_apr2021.person
# MAGIC group by gender_concept_id, gender_name

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct person_id, Research_Patient_Key, Death_Date 
# MAGIC from crisp_apr2021.person p 
# MAGIC left join viewPatient vp on p.person_id = vp.Research_Patient_Key
# MAGIC where length(trim(death_date)) > 0

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from viewPatient

# COMMAND ----------

## create a dataframe with deathdata/ create the table / persist the data

dfDeath = spark.sql("""
select distinct 
person_id, 
CAST(Death_Date as date) as death_date,
CAST(Death_Date as timestamp) as death_datetime,
cast(0 as int) as death_type_concept_id, 
cast(0 as int) as cause_concept_id, 
CAST(null as string) as cause_source_value, 
CAST(0 as int) as cause_source_value_concept_id
from crisp_apr2021.person p 
left join viewPatient vp on p.person_id = vp.Research_Patient_Key
where length(trim(death_date)) > 0
""")

# COMMAND ----------

dfDeath.count()
##24,958
##41,709

# COMMAND ----------

## create the death table
#####################################################
###
### use dbname= "crisp_apr2021"
### tablename death
###
#####################################################
dbname= "crisp_apr2021"
path="crisp-covid/{}".format(dbname)
tablename="death"

spark.sql(f"""CREATE OR REPLACE TABLE {dbname}.{tablename} (  
  person_id int,
  death_date date,
  death_datetime timestamp,
  death_type_concept_id int,
  cause_concept_id int,
  cause_source_value string,
  cause_source_concept_id int
  )  
using delta
tblproperties(delta.autoOptimize.optimizeWrite=true)
location "/mnt/{path}/{tablename}"
""")


# COMMAND ----------

#persist death data
#persist the data
dfDeath.selectExpr("*").write.format("delta").option("mergeSchema","true").mode("overwrite").save("/mnt/crisp-covid/crisp_apr2021/death")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from crisp_apr2021.death

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from crisp_apr2021.death

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(distinct person_id) from crisp_apr2021.person

# COMMAND ----------

