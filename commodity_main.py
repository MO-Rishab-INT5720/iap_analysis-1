# Databricks notebook source
dbutils.fs.ls("s3a://sg-ds-project/suryansh_quicksight/cross_sell_pred_file/COMMODITY/")

# COMMAND ----------

# MAGIC %run ./helpers/config

# COMMAND ----------

# MAGIC %run ./helpers/function

# COMMAND ----------

# MAGIC %run ./logger

# COMMAND ----------

# MAGIC %run ./autofetch_latest_month

# COMMAND ----------

# MAGIC %run ./save_file

# COMMAND ----------

import pandas as pd
import numpy as np
import logging

# COMMAND ----------

# Old Logic
# # # Base S3 path for monthly insights
# base_path = 's3://sg-ds-project/suryansh_quicksight/cross_sell_pred_file/COMMODITY/'

# # File prefix to match
# file_prefix = 'CROSSSELLCOMMODITY'

# #ref_date = datetime(2026,3,1)

# print(f"Base Path: {base_path}")
# print(f"File Prefix: {file_prefix}")
# #print(f"Reference Date: {ref_date.strftime('%Y-%m-%d')}")
# print(f"Today's Date: {datetime.now().strftime('%Y-%m-%d')}")

# COMMAND ----------

# # Base S3 path for monthly insights
base_path = 's3://sg-ds-project/suryansh_quicksight/cross_sell_pred_file/COMMODITY/'

# File prefix to match
file_prefix = 'predicted_commodity_client'

#ref_date = datetime(2026,3,1)

print(f"Base Path: {base_path}")
print(f"File Prefix: {file_prefix}")
#print(f"Reference Date: {ref_date.strftime('%Y-%m-%d')}")
print(f"Today's Date: {datetime.now().strftime('%Y-%m-%d')}")

# COMMAND ----------

latest_file_path, start_date, end_date = get_latest_monthly_insight_file(
    base_path=base_path,
    prefix=file_prefix
    #reference_date=ref_date
)

if latest_file_path:
    print("\n✓ Latest file found:")
    print(f"File: {latest_file_path}")
    print(f"Start Date: {start_date.strftime('%Y-%m-%d')}")
    print(f"End Date:   {end_date.strftime('%Y-%m-%d')}")

# COMMAND ----------

start_date = str(start_date.date())
end_date = str(end_date.date())

# COMMAND ----------

print(start_date,"|",end_date)

# COMMAND ----------

# commodity_pred_df = spark.read.parquet(latest_file_path, header=True, inferSchema=True).toPandas()
# commodity_pred_df.head()
commodity_pred_df = pd.read_parquet(latest_file_path)
commodity_pred_df.head()

# COMMAND ----------

# commodity_pred_df = spark.read.csv(r"s3://sg-ds-project/suryansh_quicksight/cross_sell_pred_file/COMMODITY/CROSSSELLCOMMODITY30__2026-02-01.csv",
#     header=True, 
#     inferSchema=True
# )
# #display(commodity_pred_df)
# commodity_pred_df = commodity_pred_df.toPandas()

# COMMAND ----------

commodity_pred_df.shape

# COMMAND ----------

commodity_pred_df.head()

# COMMAND ----------

commodity_pred_df['client_code'] = commodity_pred_df['client_code'].str.strip().str.lower()
client_list = tuple(commodity_pred_df['client_code'].str.strip().str.lower().tolist())

# COMMAND ----------

print(start_date,"|",end_date)

# COMMAND ----------

print(commodity_pred_df['insert_dt'].value_counts())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conversion Query

# COMMAND ----------

query = f"""
        select lower(trim(clientcode)) as clientcode, sauda_date, tradequantity, 
        tradeprice, transactiontype, volume_marketrate, brokerageamount
        from mofsl_datalake_prod.mosl_prod_gold.retail
        where revenuetype = 'COMMODITY'
        and lower(trim(clientcode)) in {client_list}
        and sauda_date between '{start_date}' and '{end_date}' 
        """
trade_df = spark.sql(query)
trade_df = trade_df.toPandas()

# COMMAND ----------

trade_df.shape

# COMMAND ----------

trade_df['clientcode'].nunique()

# COMMAND ----------

trade_df.rename(columns={'sauda_date':'orderdate','brokerageamount':'revenue'},inplace=True)

# COMMAND ----------

trade_df

# COMMAND ----------

# MAGIC %run ./helpers/function

# COMMAND ----------

# MAGIC %run ./helpers/config

# COMMAND ----------

summary = create_conversion_summary(trade_df, commodity_pred_df)

# COMMAND ----------

summary['isconverted'].value_counts()

# COMMAND ----------

summary.head()

# COMMAND ----------

summary.shape

# COMMAND ----------

summary['orderdate'].value_counts().sort_index()

# COMMAND ----------

# summary_path = "s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/monthwise_summary/commodity_summary_2026-03.csv"

# COMMAND ----------

# save_csv_to_s3(summary, summary_path)
# logger.info("Saved Monthly File to S3.")

# COMMAND ----------

commodity_summary = spark.read.parquet(r"s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/commodity_summary.parquet")
commodity_summary = commodity_summary.toPandas()
commodity_summary.shape

# COMMAND ----------

commodity_summary['Month'].value_counts().sort_index()

# COMMAND ----------

commodity_summary['Month'] = pd.to_datetime(commodity_summary['Month'])

# COMMAND ----------

summary['Month'].value_counts()

# COMMAND ----------

commodity_summary_updated = pd.concat([commodity_summary,summary],ignore_index=True).sort_values("Month")

# COMMAND ----------

commodity_summary_updated.shape

# COMMAND ----------

commodity_summary_updated['Month'].value_counts().sort_index()

# COMMAND ----------

# Generate monthwise summary
monthwise_summary = commodity_summary_updated.groupby('Month').agg({
    'isconverted': ['sum', 'count', lambda x: (x.sum() / len(x) * 100)],  # Total conversions, total records, conversion rate
}).round(2)

# Flatten column names
monthwise_summary.columns = ['Total_Conversions', 'Total_Records', 'Conversion_Rate_%']
monthwise_summary = monthwise_summary.reset_index()

print("Monthwise Summary:")
print(monthwise_summary)

# COMMAND ----------

# Display monthwise summary in a more detailed format
print("\n" + "="*60)
print("DETAILED MONTHWISE SUMMARY")
print("="*60)
for month in monthwise_summary['Month']:
    month_data = monthwise_summary[monthwise_summary['Month'] == month].iloc[0]
    print(f"\nMonth: {month}")
    print(f"  Total Records: {int(month_data['Total_Records'])}")
    print(f"  Total Conversions: {int(month_data['Total_Conversions'])}")
    print(f"  Conversion Rate: {month_data['Conversion_Rate_%']:.2f}%")
    print("-"*60)

# COMMAND ----------

commodity_summary_updated['Month'] = commodity_summary_updated['Month'].astype(str)
commodity_summary_updated['insert_dt'] = commodity_summary_updated['insert_dt'].astype(str)
commodity_summary_updated['orderdate'] = commodity_summary_updated['orderdate'].astype(str)

# COMMAND ----------

path = "s3a://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/"
final_file_path = "s3a://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/commodity_summary.parquet"

# COMMAND ----------

file_path = "s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/commodity_summary.csv"

# COMMAND ----------

save_csv_to_s3(commodity_summary_updated, file_path)

# COMMAND ----------

save_parquet_to_s3(commodity_summary_updated, final_file_path)
logger.info("Saved Updated Summary file successfully.")

# COMMAND ----------

dbutils.fs.ls(path)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Calculate Evauation Metrics for Each Month

# COMMAND ----------

# MAGIC %run ./metrics_calc

# COMMAND ----------

commodity_summary = spark.read.parquet("s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/commodity_summary.parquet")
commodity_summary = commodity_summary.toPandas()

# COMMAND ----------

commodity_summary_mar = commodity_summary[commodity_summary['Month'] == '2026-03-01']
commodity_summary_mar.shape

# COMMAND ----------

metrics = calculate_metrics(commodity_summary_mar)
metrics[0]

# COMMAND ----------

monthly_metrics_df = calculate_monthly_metrics(commodity_summary)

# COMMAND ----------

monthly_metrics_df

# COMMAND ----------

# MAGIC %md
# MAGIC ### Upload Metrics Data to S3

# COMMAND ----------

metrics_path = "s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/metrics_data.csv"

# COMMAND ----------

save_csv_to_s3(monthly_metrics_df, metrics_path)

# COMMAND ----------

# %fs ls dbfs:/FileStore/tables/

# COMMAND ----------

# MAGIC %md
# MAGIC ### Treatment Control Separation

# COMMAND ----------

commodity_summary = spark.read.parquet("s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/commodity_summary.parquet")
commodity_summary = commodity_summary.toPandas()
commodity_summary.shape

# COMMAND ----------

# Split ALL data based on marker column
# Treatment: ALL Campaign customers
# Control: ALL Non-Campaign customers

# Check original data
print(f"Original dataset size: {len(commodity_summary)}")
print(f"\nMarker distribution in original data:")
print(commodity_summary['marker'].value_counts())
print(f"\nNull values in marker: {commodity_summary['marker'].isna().sum()}")

# Treatment: All Campaign customers
treatment_df = commodity_summary[commodity_summary['marker'] == 'Campaign'].copy()
treatment_df['group'] = 'treatment'

# Control: All Non-Campaign customers
control_df = commodity_summary[commodity_summary['marker'] == 'Non-Campaign'].copy()
control_df['group'] = 'control'

# Combine all data
final_df = pd.concat([treatment_df, control_df], ignore_index=True)

print(f"\n{'='*60}")
print(f"FINAL SPLIT SUMMARY")
print(f"{'='*60}")
print(f"Total records in final_df: {len(final_df)}")
print(f"Records lost: {len(commodity_summary) - len(final_df)}")
print(f"\nTreatment (Campaign): {len(treatment_df)} ({len(treatment_df)/len(final_df)*100:.2f}%)")
print(f"Control (Non-Campaign): {len(control_df)} ({len(control_df)/len(final_df)*100:.2f}%)")
print(f"\nDistribution by Month and Group:")
print(final_df.groupby(['Month', 'group']).size().unstack(fill_value=0))
print(f"\nDistribution by Marker and Group:")
print(pd.crosstab(final_df['marker'], final_df['group'], margins=True))

# COMMAND ----------

final_df.shape

# COMMAND ----------

final_df['group'].value_counts()

# COMMAND ----------

# Create decile-wise summary for each month
decile_summary_data = []

for month in sorted(final_df['Month'].unique()):
    
    month_data = final_df[final_df['Month'] == month]

    treatment_month = month_data[month_data['group'] == 'treatment']
    control_month = month_data[month_data['group'] == 'control']

    overall_treatment_conv_rate = treatment_month['isconverted'].sum() / len(treatment_month) if len(treatment_month) > 0 else 0
    overall_control_conv_rate = control_month['isconverted'].sum() / len(control_month) if len(control_month) > 0 else 0
    overall_total_conv_rate = month_data['isconverted'].sum() / len(month_data) if len(month_data) > 0 else 0

    # cumulative trackers
    cum_treatment_total = 0
    cum_treatment_converted = 0
    cum_control_total = 0
    cum_control_converted = 0
    cum_total = 0
    cum_total_converted = 0

    for decile in range(1, 11):

        decile_data = month_data[month_data['decile_prob'] == decile]

        # Treatment
        treatment_decile = decile_data[decile_data['group'] == 'treatment']
        treatment_total = len(treatment_decile)
        treatment_converted = treatment_decile['isconverted'].sum() if treatment_total > 0 else 0
        treatment_conversion_rate = (treatment_converted / treatment_total) if treatment_total > 0 else 0
        treatment_revenue = treatment_decile['revenue'].sum() if treatment_total > 0 else 0
        treatment_volume = treatment_decile['volume_marketrate'].sum() if treatment_total > 0 else 0
        treatment_lift = treatment_conversion_rate / overall_treatment_conv_rate if overall_treatment_conv_rate > 0 else 0

        # Control
        control_decile = decile_data[decile_data['group'] == 'control']
        control_total = len(control_decile)
        control_converted = control_decile['isconverted'].sum() if control_total > 0 else 0
        control_conversion_rate = (control_converted / control_total) if control_total > 0 else 0
        control_revenue = control_decile['revenue'].sum() if control_total > 0 else 0
        control_volume = control_decile['volume_marketrate'].sum() if control_total > 0 else 0
        control_lift = control_conversion_rate / overall_control_conv_rate if overall_control_conv_rate > 0 else 0

        # Total
        decile_total = len(decile_data)
        decile_converted = decile_data['isconverted'].sum() if decile_total > 0 else 0
        decile_conversion_rate = (decile_converted / decile_total) if decile_total > 0 else 0
        decile_revenue = decile_data['revenue'].sum() if decile_total > 0 else 0
        decile_volume = decile_data['volume_marketrate'].sum() if decile_total > 0 else 0
        total_lift = decile_conversion_rate / overall_total_conv_rate if overall_total_conv_rate > 0 else 0

        # Incremental Lift
        incremental_lift = ((treatment_conversion_rate - control_conversion_rate) / control_conversion_rate * 100) if control_conversion_rate > 0 else 0

        # Update cumulative values
        cum_treatment_total += treatment_total
        cum_treatment_converted += treatment_converted

        cum_control_total += control_total
        cum_control_converted += control_converted

        cum_total += decile_total
        cum_total_converted += decile_converted

        # Cumulative conversion rates
        treatment_cum_conv_rate = cum_treatment_converted / cum_treatment_total if cum_treatment_total > 0 else 0
        control_cum_conv_rate = cum_control_converted / cum_control_total if cum_control_total > 0 else 0
        total_cum_conv_rate = cum_total_converted / cum_total if cum_total > 0 else 0

        # Cumulative lift
        treatment_cum_lift = treatment_cum_conv_rate / overall_treatment_conv_rate if overall_treatment_conv_rate > 0 else 0
        control_cum_lift = control_cum_conv_rate / overall_control_conv_rate if overall_control_conv_rate > 0 else 0
        total_cum_lift = total_cum_conv_rate / overall_total_conv_rate if overall_total_conv_rate > 0 else 0

        decile_summary_data.append({
            'Month': month,
            'Decile': decile,

            'Treatment_Total': treatment_total,
            'Treatment_Converted': int(treatment_converted),
            'Treatment_Conversion_Rate (%)': round(treatment_conversion_rate, 4),
            'Treatment_Lift': round(treatment_lift, 2),
            'Treatment_Cum_Lift': round(treatment_cum_lift, 2),
            'Treatment_Revenue': round(treatment_revenue, 2),
            'Treatment_Volume': round(treatment_volume, 2),

            'Control_Total': control_total,
            'Control_Converted': int(control_converted),
            'Control_Conversion_Rate (%)': round(control_conversion_rate, 4),
            'Control_Lift': round(control_lift, 2),
            'Control_Cum_Lift': round(control_cum_lift, 2),
            'Control_Revenue': round(control_revenue, 2),
            'Control_Volume': round(control_volume, 2),

            'Total_Customers': decile_total,
            'Total_Converted': int(decile_converted),
            'Total_Conversion_Rate (%)': round(decile_conversion_rate, 4),
            'Total_Lift': round(total_lift, 2),
            'Total_Cum_Lift': round(total_cum_lift, 2),
            'Total_Revenue': round(decile_revenue, 2),
            'Total_Volume': round(decile_volume, 2),

            'Incremental_Lift (%)': round(incremental_lift, 2)
        })

decile_summary_df = pd.DataFrame(decile_summary_data)
decile_summary_df

# COMMAND ----------

# Print monthly summary of decile_summary_df
print("="*80)
print("MONTHLY DECILE-WISE SUMMARY")
print("="*80)

for month in sorted(decile_summary_df['Month'].unique()):
    # print(f"\n{'='*80}")
    # print(f"MONTH: {month}")
    # print(f"{'='*80}")
    
    month_deciles = decile_summary_df[decile_summary_df['Month'] == month]
    
    # Display the data for this month
    # print(month_deciles.to_string(index=False))
    
    # Monthly totals
    month_treatment_total = month_deciles['Treatment_Total'].sum()
    month_treatment_converted = month_deciles['Treatment_Converted'].sum()
    month_treatment_revenue = month_deciles['Treatment_Revenue'].sum()
    month_treatment_volume = month_deciles['Treatment_Volume'].sum()
    month_control_total = month_deciles['Control_Total'].sum()
    month_control_converted = month_deciles['Control_Converted'].sum()
    month_control_revenue = month_deciles['Control_Revenue'].sum()
    month_control_volume = month_deciles['Control_Volume'].sum()
    month_total_customers = month_deciles['Total_Customers'].sum()
    month_total_converted = month_deciles['Total_Converted'].sum()
    month_total_revenue = month_deciles['Total_Revenue'].sum()
    month_total_volume = month_deciles['Total_Volume'].sum()

    print(f"\n{'-'*80}")
    print(f"MONTH TOTALS:")
    print(f"Treatment: {month_treatment_total} customers, {month_treatment_converted} converted ({month_treatment_converted/month_treatment_total*100:.2f}%), Revenue: {month_treatment_revenue}, Volume: {month_treatment_volume}")
    print(f"Control: {month_control_total} customers, {month_control_converted} converted ({month_control_converted/month_control_total*100:.2f}%), Revenue: {month_control_revenue}, Volume: {month_control_volume}")
    print(f"Total: {month_total_customers} customers, {month_total_converted} converted ({month_total_converted/month_total_customers*100:.2f}%), Revenue: {month_total_revenue}, Volume: {month_total_volume}")
    print(f"{'-'*80}")

print(f"\n{'='*80}")
print("END OF SUMMARY")
print("="*80)

# COMMAND ----------

decile_summary_df.shape

# COMMAND ----------

trmt_ctrl_path = "s3a://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/trmt_ctrl.csv"

# COMMAND ----------

save_csv_to_s3(decile_summary_df, trmt_ctrl_path)
logger.info("Saved Treatment Control Data to S3.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Treatment Control Transformed

# COMMAND ----------

trmt_ctrl_df = spark.read.csv("s3a://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/trmt_ctrl.csv", header=True, inferSchema=True)
trmt_ctrl_df = trmt_ctrl_df.toPandas()
trmt_ctrl_df

# COMMAND ----------

# Create empty list to store transformed rows
transformed_data = []

for _, row in trmt_ctrl_df.iterrows():

    month = row['Month']
    decile = row['Decile']

    # Segment mapping
    if decile in [1, 2]:
        segment = "High"
    elif decile in [3, 4, 5]:
        segment = "Medium"
    else:
        segment = "Low"

    # -----------------------
    # Treatment metrics
    # -----------------------
    treatment_metrics = {
        'Total': row['Treatment_Total'],
        'Converted': row['Treatment_Converted'],
        'Conversion_Rate (%)': row['Treatment_Conversion_Rate (%)'],
        'Revenue': row['Treatment_Revenue'],
        'Volume': row['Treatment_Volume'],
        'Cumulative_Lift': row['Treatment_Cum_Lift']
    }

    for metric_name, value in treatment_metrics.items():
        transformed_data.append({
            'Month': month,
            'Decile': decile,
            'Segment (Decile)': segment,
            'Group': 'Treatment',
            'Metric_Name': metric_name,
            'Value': value
        })

    # -----------------------
    # Control metrics
    # -----------------------
    control_metrics = {
        'Total': row['Control_Total'],
        'Converted': row['Control_Converted'],
        'Conversion_Rate (%)': row['Control_Conversion_Rate (%)'],
        'Revenue': row['Control_Revenue'],
        'Volume': row['Control_Volume'],
        'Cumulative_Lift': row['Control_Cum_Lift']
    }

    for metric_name, value in control_metrics.items():
        transformed_data.append({
            'Month': month,
            'Decile': decile,
            'Segment (Decile)': segment,
            'Group': 'Control',
            'Metric_Name': metric_name,
            'Value': value
        })

    # -----------------------
    # Total metrics
    # -----------------------
    total_metrics = {
        'Customers': row['Total_Customers'],
        'Converted': row['Total_Converted'],
        'Conversion_Rate (%)': row['Total_Conversion_Rate (%)'],
        'Revenue': row['Total_Revenue'],
        'Volume': row['Total_Volume'],
        'Cumulative_Lift': row['Total_Cum_Lift']
    }

    for metric_name, value in total_metrics.items():
        transformed_data.append({
            'Month': month,
            'Decile': decile,
            'Segment (Decile)': segment,
            'Group': 'Total',
            'Metric_Name': metric_name,
            'Value': value
        })

# Create transformed dataframe
df_transformed = pd.DataFrame(transformed_data)
df_transformed

# COMMAND ----------

transformed_path = "s3a://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/trmt_ctrl_transformed.csv"

# COMMAND ----------

save_csv_to_s3(df_transformed, transformed_path)

# COMMAND ----------

# s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/manifests/manifest_metrics_data.json