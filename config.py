# Databricks notebook source
config_params = {
    'dev':{
        'BUCKETNAME':'mofsl-bnd-dev-harmonized',
        'DataLakeRedshiftARN' : 'arn:aws:iam::588579240921:role/mofsl-data-science-redshift-role',
        'RedshiftRoleName'    : 'DataLakeRedshiftAssumeRoleSession'
    }, 
    'prod':{
        'BUCKETNAME':'mofsl-bnd-prod-harmonized',
        'DataLakeRedshiftARN' : 'arn:aws:iam::115947903376:role/mofsl-data-science-redshift-role',
        'RedshiftRoleName' : 'DataLakeRedshiftAssumeRoleSession'              
    }
}
pred_file_path = {'lumsum_pred':"s3://mofsl-bnd-dev-harmonized/datascience/trans/monthly_insights/CROSSSELLMFLUMPSUM30_FRANCHISEE_2025-11-01.csv",
            'sip_pred':'s3://mofsl-bnd-dev-harmonized/datascience/trans/monthly_insights/CROSSSELLMFSIP30_FRANCHISEE_2025-11-01.csv',
            'mtf_pred':'s3://mofsl-bnd-dev-harmonized/datascience/trans/monthly_insights/CROSSSELLMTF30_CLOSE-FR_2025-11-01.csv',
            'iap_pred':'s3://mofsl-bnd-dev-harmonized/datascience/trans/monthly_insights/CROSSSELLIAP30_FRANCHISEE_2025-11-01.csv',
            'commodity_pred_nov':'s3://mofsl-bnd-dev-harmonized/datascience/trans/monthly_insights/CROSSSELLCOMMODITY30_ONLINE_2025-11-07.csv',
            'commodity_pred_dec':'s3://mofsl-bnd-dev-harmonized/datascience/trans/monthly_insights/CROSSSELLCOMMODITY30_ONLINE_2025-12-01.csv'}

cols = ['client_code', 'channel',
       'model_prob', 'decile_prob', 'pred_reason_cd', 'insight_cd',
       'insert_dt', 'Marker', 'Arm', 'mobile',
       'orderdate', 'revenue', 'volume_marketrate', 'isconverted','Month']

