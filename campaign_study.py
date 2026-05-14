# Databricks notebook source
# MAGIC %sql
# MAGIC select * from mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date between '2026-03-01' and '2026-03-31'
# MAGIC and get_json_object(eventprops, '$.Campaign name') in ('COMM_WA_REG_270326_Prod_Segment 1A-Friday')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT get_json_object(eventprops, '$.Campaign type'), count(*)
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date = '2026-03-09' 
# MAGIC and get_json_object(eventprops, '$.Campaign name') = 'MTF_DS_Cross sell_Education_090326'
# MAGIC group by get_json_object(eventprops, '$.Campaign type')

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT get_json_object(eventprops, '$.Campaign type')
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date = '2026-03-09' 
# MAGIC and get_json_object(eventprops, '$.Campaign name') = 'Affluence_emerald_to_ruby_0-30_champion_loyal_MTF_LongTerm1_APN_090326'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date = '2026-03-27'
# MAGIC and get_json_object(eventprops, '$.Campaign name') = 'COMM_WA_REG_270326_Prod_Segment 1A-Friday'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT eventname
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date between '2026-03-01' and '2026-03-31'
# MAGIC and get_json_object(eventprops, '$.Campaign name') = 'COMM_WA_REG_270326_Prod_Segment 1A-Friday'

# COMMAND ----------

{"Campaign id":"1773040844","Campaign labels":["cdp"],"Campaign name":"MTF_DS_Cross sell_Education_090326","Campaign type":"Email","Variant":"wzrk_default"}

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC -- distinct get_json_object(eventprops, '$.Source') AS source
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date = '2026-03-09' 
# MAGIC and get_json_object(eventprops, '$.Campaign name') = 'MTF_DS_Cross sell_Education_090326'
# MAGIC and eventname = 'Notification Sent'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT      profile_identity,
# MAGIC             eventname,
# MAGIC             ts_date,
# MAGIC             get_json_object(eventprops, '$.Campaign id') AS campaign_id,
# MAGIC             get_json_object(eventprops, '$.Campaign name') AS campaign_name,
# MAGIC             get_json_object(eventprops, '$.Campaign labels') AS campaign_CDP,
# MAGIC             get_json_object(eventprops, '$.Campaign type') AS campaign_channel
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date = '2026-03-09' 
# MAGIC and get_json_object(eventprops, '$.Campaign name') = 'MTF_DS_Cross sell_Education_090326'
# MAGIC and eventname = 'Notification Sent'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC -- profile_identity,
# MAGIC --             eventname,
# MAGIC --             ts_date,
# MAGIC --             get_json_object(eventprops, '$.Campaign id') AS campaign_id,
# MAGIC --             get_json_object(eventprops, '$.Campaign name') AS campaign_name,
# MAGIC --             get_json_object(eventprops, '$.Campaign labels') AS campaign_CDP,
# MAGIC --             get_json_object(eventprops, '$.Campaign type') AS campaign_channel
# MAGIC FROM mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC WHERE ts_date = '2026-03-09' 
# MAGIC and get_json_object(eventprops, '$.Campaign name') = 'MTF_DS_Cross sell_Education_090326'
# MAGIC and eventname = 'Notification Delivered'

# COMMAND ----------

{"CT Source":"SendGrid","Campaign labels":["cdp"],"Campaign name":"MTF_DS_Cross sell_Education_090326","Campaign type":"Email","wzrk_id":"1773040844_20260309","wzrk_pivot":"wzrk_default"}

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*)
# MAGIC         -- profile_identity, 
# MAGIC         -- ts_date, 
# MAGIC         -- eventname, 
# MAGIC         -- Campaign_id,
# MAGIC         -- Sub_campaign_id,
# MAGIC         -- Campaign_name,
# MAGIC         -- Campaign_type
# MAGIC         from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_sent
# MAGIC         where ts_date = '2026-03-09'
# MAGIC         and Campaign_name = 'MTF_DS_Cross sell_Education_090326'
# MAGIC         -- and Campaign_name like '%MTF%'
# MAGIC         -- and lower(Campaign_name) like '%cross%'

# COMMAND ----------

# MAGIC %sql
# MAGIC select
# MAGIC         profile_identity, 
# MAGIC         ts_date, 
# MAGIC         eventname, 
# MAGIC         Campaign_id,
# MAGIC         Sub_campaign_id,
# MAGIC         Campaign_name,
# MAGIC         Campaign_type,
# MAGIC         eventprops
# MAGIC         from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_viewed
# MAGIC         where ts_date = '2026-03-09'
# MAGIC         and Campaign_name like '%MTF%'
# MAGIC         and lower(Campaign_name) like '%cross%'

# COMMAND ----------

{"Campaign labels":["cdp"],"Campaign name":"MTF_DS_Cross sell_Education_160226","Campaign type":"Email","Client Name":"Unidentified","User Agent":"Mozilla/5.0","wzrk_id":"1771225580_20260223","wzrk_pivot":"wzrk_default"}

# COMMAND ----------

# 1773040844 - march mtf

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT eventprops FROM mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_sent
# MAGIC limit 2

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC             profile_identity,
# MAGIC             eventname,
# MAGIC             ts_date,
# MAGIC             get_json_object(eventprops, '$.Campaign id') AS campaign_id,
# MAGIC             get_json_object(eventprops, '$.Campaign name') AS campaign_name
# MAGIC         FROM mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_sent
# MAGIC         limit 2

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct(eventname) from mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC where ts_date between '2026-03-01' and '2026-03-31'

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct(profile_platform) from mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC where ts_date between '2026-03-01' and '2026-03-31'

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct(deviceinfo_browser) from mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena
# MAGIC where ts_date between '2026-03-01' and '2026-03-31'

# COMMAND ----------

# MAGIC %sql
# MAGIC select distinct(eventname) from mofsl_datalake_prod.quicksight_prod_gold.superapp_financialyear_events_data_athena limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_sent
# MAGIC -- where profile_identity = 'ABHP1530'
# MAGIC -- and ts_date between '2026-03-01' and '2026-03-31'
# MAGIC -- and Campaign_name like '%MTF%'
# MAGIC -- and lower(Campaign_name) like '%cross%'
# MAGIC
# MAGIC -- select * from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_viewed
# MAGIC -- select * from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_clicked
# MAGIC -- select * from mofsl_datalake_prod.online_prod_gold.rj_superapp_push_impressions

# COMMAND ----------

# %sql
# select
#         profile_identity, 
#         ts_date, 
#         eventname, 
#         Campaign_id,
#         Sub_campaign_id,
#         Campaign_name,
#         Campaign_type
#         from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_sent
#         where ts_date between '2026-02-01' and '2026-02-28'
#         and Campaign_name like '%MTF%'
#         and lower(Campaign_name) like '%cross%'

# COMMAND ----------

# %sql
# select
#         profile_identity, 
#         ts_date, 
#         eventname, 
#         Campaign_id,
#         Sub_campaign_id,
#         Campaign_name,
#         Campaign_type
#         from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_viewed
#         where ts_date between '2026-02-01' and '2026-02-28'
#         and Campaign_name like '%MTF%'
#         and lower(Campaign_name) like '%cross%'

# COMMAND ----------

# %sql
# select
#         profile_identity, 
#         ts_date, 
#         eventname, 
#         Campaign_id,
#         Sub_campaign_id,
#         Campaign_name,
#         Campaign_type
#         from mofsl_datalake_prod.online_prod_gold.rj_superapp_notification_clicked
#         where ts_date between '2026-02-01' and '2026-02-28'
#         and Campaign_name like '%MTF%'
#         and lower(Campaign_name) like '%cross%'

# COMMAND ----------

# %sql
# SELECT  profile_identity,
#         eventname,
#         ts_date,
#         Campaign_id, 
#         Sub_campaign_id
#         FROM mofsl_datalake_prod.online_prod_gold.rj_superapp_push_impressions
#         WHERE ts_date between '2026-02-01' AND '2026-02-28'
#         and Sub_campaign_id in ('1771225580_20260216','1771225580_20260223','1771225969_20260216','1771225969_20260223')