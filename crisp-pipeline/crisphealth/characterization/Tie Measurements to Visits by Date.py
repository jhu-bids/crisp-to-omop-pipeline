# Databricks notebook source
# MAGIC %md
# MAGIC This notebook is meant tie measurements to visits by date, since in the new january2022 projections some of the measurements don't directly tie to the relevant visit_occurrence_ids. If I don't find a visit to tie it to, I will assume it is an outpatient measurement. The final output of this can be used to determine what visit and what kind of visit each measurement came from, and which care site it came from. 
# MAGIC
# MAGIC In the new updated data, a bunch of measurement data (likely COVID testing) has been tied to an arbitrary visit_occurrence_id that contains no information.
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 15 July 2022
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

# Pull in data.
visit = spark.table('crisp_jan2022_update.visit_occurrence').select('visit_occurrence_id', 'person_id', 'visit_start_date', 'visit_end_date', 'visit_source_value', 'care_site_id')
meas = spark.table('crisp_jan2022_update.measurement').select('measurement_id', 'visit_occurrence_id', 'person_id', 'measurement_date')

# COMMAND ----------

# Find measurements where it is properly linked to visits with information.

# Put the measurement and visit data together on visit occurrence id. 
meas_by_vis_id = meas.join(visit, on = ['visit_occurrence_id', 'person_id'], how = 'outer')

# Check how many measurements don't have corresponding visits with real info, and get the IDs.
no_visit = meas_by_vis_id.where(col('visit_source_value').isNull() )
print(no_visit.select('visit_occurrence_id').distinct().count())
print(no_visit.count())
display(no_visit)
no_visit = no_visit.select('measurement_id')

# Set aside measurements with real visits. 
meas_by_vis_id = meas_by_vis_id.where(col('visit_source_value').isNotNull() )

# COMMAND ----------

# For measurements missing real visits, put the measurement and visit data together based on date instead.

# Get just the measurements without meaningful visit info.
meas_by_date = meas.drop('visit_occurrence_id').join(no_visit, on = 'measurement_id', how = 'inner')
# Tack on all possible visits and find the right one(s). 
meas_by_date = meas_by_date.join(visit, on = 'person_id', how = 'outer')
# For one day visits, they may have a start but no end date. 
one_day = (meas_by_date['measurement_date'] == meas_by_date['visit_start_date']) & (col('visit_end_date').isNull())
multi_day = (meas_by_date['measurement_date'] >= meas_by_date['visit_start_date']) & (meas_by_date['measurement_date'] <= meas_by_date['visit_end_date'])

# For remaining measurements that could not be matched to any visit using dates, just assign visit_source_value as Outpatient.
no_visit = meas_by_date.where( ~(one_day | multi_day) )
meas_by_date = meas_by_date.where( one_day | multi_day )

print('Count of visits that had measurements by date: ', meas_by_date.count())
print('Count of measurements that found visits by date: ', meas_by_date.select('measurement_id').distinct().count())

display(meas_by_date)
print('Count of measurements that didnt find visits by date: ', no_visit.select('measurement_id').distinct().count())
display(no_visit)


# COMMAND ----------

# Save off converter table to go from measurements to visit type. 

no_visit = no_visit.select('measurement_id', 'measurement_date', 'person_id').distinct() 
# Tack on outpatient as visit_source_value for measurements with no visit info. 
no_visit = no_visit.withColumn('visit_source_value', lit('Outpatient') )
no_visit = no_visit.withColumn('visit_occurrence_id', lit(None).cast(StringType()) )

# These are for testing and can be removed when actually creating the final converter table. 
no_visit = no_visit.withColumn('visit_start_date', lit(None).cast(StringType()) )
no_visit = no_visit.withColumn('visit_end_date', lit(None).cast(StringType()) )
no_visit = no_visit.withColumn('care_site_id', lit(None).cast(StringType()) )

# display(meas_by_vis_id)
# display(meas_by_date)
# display(no_visit)

# Reorder them to match and get relevant columns.
meas_by_vis_id = meas_by_vis_id.select('visit_occurrence_id', 'measurement_id', 'person_id', 'measurement_date', 'visit_source_value', 'care_site_id')
meas_by_date = meas_by_date.select('visit_occurrence_id', 'measurement_id', 'person_id', 'measurement_date', 'visit_source_value', 'care_site_id')
no_visit = no_visit.select('visit_occurrence_id', 'measurement_id', 'person_id', 'measurement_date', 'visit_source_value', 'care_site_id')

# Put all the info together. 
all_meas = no_visit.union(meas_by_vis_id)
all_meas = all_meas.union(meas_by_date)
display(all_meas)
print('measurements: ', all_meas.count())


all_meas.write.mode("overwrite").saveAsTable("meas_to_visits_and_types")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE meas_to_visits_and_types
# MAGIC

# COMMAND ----------

