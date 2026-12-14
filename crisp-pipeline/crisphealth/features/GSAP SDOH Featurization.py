# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant to make features by attaching location data from patients to SDOH from the GSAP database. 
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

# Schema to save off feature data to and pull labels from. 
schema_name = 'identify_long_cov_v2'
data_schema_name = 'crisp_jan2022_update'

# Data imports. 
pers = spark.table(data_schema_name + '.person').select('person_id', 'location_id')
loc = spark.table(data_schema_name + '.location').select('location_id', 'zip', 'location_source_value')
loc = pers.join(loc, on = 'location_id', how = 'left')
display(loc)

# GSAP data. Has block groups that are 12 digits long.
gsap = spark.table('default.gsapvars_tract_all_states').select('*')
# gsap = spark.table('default.gsapvars_bg').select('*')
# Drop columns that can't be used for features. NAME because it's just a translation of where the GEOID block group actually is, latinx/not_latinx is all null.
gsap = gsap.drop('NAME', 'sumlevel.x', 'sumlevel.y', 'sumlevel')
# Add prefix onto all GSAP data to clarify the feature data. 
for name in gsap.schema.names:
  if name != 'GEOID':
    gsap = gsap.withColumnRenamed(name, 'gsap_' + name)
display(gsap)

# COMMAND ----------

# Pull the last 15 digits of the location source value, and the first 12 of those which should be block group.
block = loc.select('person_id', 'location_id', substring( col('location_source_value') , -15, 11).cast('bigint').alias('tracts')  )
display(block)

# Join on tracts. 
block = block.join(gsap.withColumnRenamed('GEOID', 'tracts'), on = 'tracts', how = 'inner')

# Attach tracts GSAP data to the labels. 
labels = spark.table(schema_name + '.labels').select('person_id', 'obs_end')
block = block.join(labels, on = 'person_id', how = 'right')

# Drop columns that aren't actual features.
block = block.drop('location_id', 'tracts')

# get number of samples
print("# of samples: " + str( block.count() ) )

# Make all feature data numeric and get rid of strings indicating missing data.
for name in block.schema.names:
  if (name != 'person_id') & (name != 'obs_end'):
    block = block.withColumn(name, col(name).cast('float') )

# Save off the data. 

block.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(schema_name + ".gsap_bg_tract_feat")
display(block)


# COMMAND ----------

# Get proportions of patients with these measurements. 
means = block.drop('person_id', 'obs_end')
means = means.agg(*(avg(c).alias(c) for c in means.columns))
display(means)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE IF EXISTS pos_out_cov_test_pred_cov_inpat.gsap_bg_feat
# MAGIC -- DROP TABLE identify_long_cov.gsap_bg_tract_feat;
# MAGIC -- DROP TABLE pos_cov_test_pred_long_cov_visit.gsap_bg_tract_feat;

# COMMAND ----------

# Check how many people are missing data. 
display(block.dropna())
print(block.dropna().count())

# COMMAND ----------

