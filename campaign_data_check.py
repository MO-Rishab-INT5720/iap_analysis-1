# Databricks notebook source
# MAGIC %sql
# MAGIC select  * from mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC limit 10

# COMMAND ----------

# MAGIC %md
# MAGIC {"CT App Version":"6.0.33","CT Session Id":1754672342,"CT Source":"Mobile","Client Code":"FIFI0372","Source":"MF Scheme Page --> Returns & Rankings"}

# COMMAND ----------

# MAGIC %sql
# MAGIC select eventprops, profile_identity, ts_date, eventname from mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC where ts_date between '2026-02-01' and '2026-02-28'
# MAGIC and eventname
# MAGIC limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from mofsl_datalake_prod.mosl_prod_gold.cbos_client_denormalized limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC select finalsegment, count(dimsubsegment), count(*) as count 
# MAGIC from mofsl_datalake_prod.mosl_prod_gold.cbos_client_denormalized
# MAGIC group by finalsegment, dimsubsegment
# MAGIC order by count desc

# COMMAND ----------

# MAGIC %sql
# MAGIC select dimsub