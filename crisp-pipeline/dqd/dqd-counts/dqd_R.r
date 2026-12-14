# Databricks notebook source
install.packages("devtools")

# COMMAND ----------

Sys.setenv(JAVA_HOME="/usr/lib/jvm/zulu8/jre")

# COMMAND ----------

install.packages('rJava')

# COMMAND ----------

install.packages("DatabaseConnector", INSTALL_opts="--no-multiarch")

# COMMAND ----------

devtools::install_github("OHDSI/DataQualityDashboard")

# COMMAND ----------

install.packages("RJDBC")
require("RJDBC")

# COMMAND ----------

# MAGIC %sh
# MAGIC # which java
# MAGIC # ls -l /usr/java/etc/alternatives/java
# MAGIC ln -s usr/lib/jvm/zulu8/jre /usr/lib/jvm/default-java

# COMMAND ----------

# MAGIC %sh
# MAGIC ls -l /usr/lib/jvm/zulu8