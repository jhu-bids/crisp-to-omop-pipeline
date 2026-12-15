# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to characterize the process of making features by attaching location data from patients to SDOH from the GSAP database. 
# MAGIC
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 5 May 2022
# MAGIC
# MAGIC Runtime: 5 min
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

# Data imports. 

pers = spark.table('crisp_sep2021.person').select('person_id', 'location_id')
loc = spark.table('crisp_sep2021.location').select('location_id', 'zip', 'location_source_value')
loc = pers.join(loc, on = 'location_id', how = 'left')
display(loc)

# GSAP data. Has block groups that are 12 digits long.
gsap = spark.table('default.gsapvars_bg').select('*')
# Drop columns that can't be used for features. NAME because it's just a translation of where the GEOID block group actually is, latinx/not_latinx is all null.
gsap = gsap.drop('NAME', 'latinx', 'not_latinx')
# Add prefix onto all GSAP data to clarify the feature data. 
for name in gsap.schema.names:
  if name != 'GEOID':
    gsap = gsap.withColumnRenamed(name, 'gsap_' + name)
display(gsap)

# COMMAND ----------

# Value counts and proportions function using spark DFs. 
def val_counts_props(spark_df, col_name):
  df_counts = spark_df.groupBy(col_name).count().orderBy(col('count').desc())
  count_sum = df_counts.select('count').groupBy().sum().collect()[0][0]
  df_counts = df_counts.withColumn('Proportion', col('count')/count_sum)
  display(df_counts)
  
# Look at how many are missing zip codes. 
val_counts_props(loc, 'zip')

# Split location source value to get block group.
# Splitting by the dash doesn't work right for some of them.
# block = loc.select('person_id', 'location_id', split( col('location_source_value') , '-').getItem(-1).alias('block_group')  )

# Instead, pull the last 15 digits of the location source value, and the first 12 of those which should be block group.
block = loc.select('person_id', 'location_id', substring( col('location_source_value') , -15, 12).cast('long').alias('block_group')  )

display(block)

# Check missingess. 
val_counts_props(block, 'block_group')

# Instead, pull the last 2 digits of the block group representing which state its in to get proportion of data in/out of state (Maryland is 24).
state = loc.select('person_id', 'location_id', substring( col('location_source_value') , -15, 2).alias('state_code')  )
# Check missingess. 
val_counts_props(state, 'state_code')

# Join on block groups. 
block = block.join(gsap.withColumnRenamed('GEOID', 'block_group'), on = 'block_group', how = 'inner')

for name in block.schema.names:
  if (name != 'person_id') & (name != 'location_id') & (name != 'block_group'):
    block = block.withColumn(name, col(name).cast('float') )

# Check missingness.
val_counts_props(block, 'block_group')
