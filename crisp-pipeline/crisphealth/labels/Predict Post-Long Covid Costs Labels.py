# Databricks notebook source
# MAGIC %md
# MAGIC Looks over patients that were identified as having LC by an LC ID model, ensures they have enough data (6 months post-prediction), and then estimates their utilization after the prediction, based on number of outpatient, ED, and inpatient visits. 
# MAGIC
# MAGIC Primary keys per sample in the final labels are person_id and obs_end. 
# MAGIC
# MAGIC Written by Kirby.
# MAGIC
# MAGIC Created 29 Nov 2022
# MAGIC
# MAGIC Runtime: 10 min
# MAGIC

# COMMAND ----------

# Package setup
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# COMMAND ----------

data_schema_name = 'crisp_jan2022_update'


# COMMAND ----------

# Pull ID LC labels.
id_lc = spark.table('identify_long_cov_v2.labels').select('person_id', 'obs_end')
print(id_lc.count())

# Determine if samples have enough post-prediction data.
id_lc = id_lc.withColumn('post_lc_period_end', date_add(col('obs_end'), 180))
id_lc = id_lc.where(col('post_lc_period_end') <= lit('2021-03-31') )
print(id_lc.count())
display(id_lc)

# COMMAND ----------

# Count up visits by type in the post-prediction timeframe.

# Get relevant visits. 
visit = spark.table(data_schema_name +'.visit_occurrence').select('person_id', 'visit_start_date', 'visit_end_date', 'visit_source_value')
visit = visit.join(id_lc, on='person_id', how='right')
visit = visit.where((col('obs_end') <= col('visit_start_date')) & (col('visit_end_date') <= col('post_lc_period_end') ))  

# Make a column that indicates if that row is a visit type we're interested in, and the length of the visit.
visit = visit.withColumn('post_lc_ed_visits', ( ( col('visit_source_value') == 'Outpatient with ED' ) | 
                                                ( col('visit_source_value') == 'Inpatient with ED' ) |
                                                ( col('visit_source_value') == 'Chronic patient with ED' ) ).cast('integer') )
visit = visit.withColumn('post_lc_outpat_visits', ( ( col('visit_source_value') == 'Outpatient with ED' ) | 
                                                    ( col('visit_source_value') == 'Outpatient' ) |
                                                    ( col('visit_source_value') == 'Chronic patient with ED' ) | 
                                                    ( col('visit_source_value') == 'Chronic patient' ) ).cast('integer') )
visit = visit.withColumn('post_lc_inpat_visits', ( ( col('visit_source_value') == 'Inpatient' ) | 
                                                 ( col('visit_source_value') == 'Inpatient with ED' ) ).cast('integer') )
visit = visit.withColumn('post_lc_visit_days', datediff(col('visit_end_date'), col('visit_start_date')) + 1)
visit = visit.withColumn('post_lc_inpat_days', col('post_lc_inpat_visits') * col('post_lc_visit_days'))
display(visit)
visit = visit.drop('visit_start_date', 'visit_end_date', 'visit_source_value', 'post_lc_period_end', 'post_lc_visit_days', 'post_lc_inpat_visits')
visit = visit.groupBy('person_id', 'obs_end').agg(sum('post_lc_ed_visits').alias('post_lc_ed_visits'),
                                                  sum('post_lc_outpat_visits').alias('post_lc_outpat_visits'),
                                                  sum('post_lc_inpat_days').alias('post_lc_inpat_days'))
display(visit)

# Calculate estimated cost. 
visit = visit.withColumn('post_lc_cost', (col('post_lc_outpat_visits') * 478) + (col('post_lc_ed_visits') * 530) + (col('post_lc_inpat_days') * 2543.5) )
print(visit.count())
display(visit)

# Tack on patients with no visits at all and impute with 0.
post_costs = spark.table('identify_long_cov_v2.labels').select('person_id', 'obs_end')
post_costs = post_costs.join(visit, on=['person_id', 'obs_end'], how='left')
post_costs = post_costs.fillna(0)
print(post_costs.count())
display(post_costs)

post_costs.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable('pred_post_lc_cost.labels')



# COMMAND ----------

plt.figure()
plt.title('Post Prediction Estimated Costs')
plt.xlabel('Estimated Costs')
plt.ylabel('# of Patients')
plt.yscale('log')
post_costs.toPandas()['post_lc_cost'].hist(bins=20)

plt.figure()
plt.title('Post Prediction Outpat Visits')
plt.xlabel('Outpat Visits')
plt.ylabel('# of Patients')
plt.yscale('log')
post_costs.toPandas()['post_lc_outpat_visits'].hist(bins=20)

plt.figure()
plt.title('Post Prediction ED Visits')
plt.xlabel('ED Visits')
plt.ylabel('# of Patients')
plt.yscale('log')
post_costs.toPandas()['post_lc_ed_visits'].hist(bins=20)

plt.figure()
plt.title('Post Prediction Inpat Days')
plt.xlabel('Inpat Days')
plt.ylabel('# of Patients')
plt.yscale('log')
post_costs.toPandas()['post_lc_inpat_days'].hist(bins=20)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CREATE SCHEMA pred_post_lc_cost
# MAGIC -- DROP TABLE predict_post_lc_cost.labels
# MAGIC

# COMMAND ----------

