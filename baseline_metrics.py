# Databricks notebook source
import pandas as pd

# COMMAND ----------

baseline = spark.read.csv('s3://sg-ds-project/suryansh_quicksight/cross_sell_dashboard/commodity/July_commodity.csv', header=True, inferSchema=True)
baseline = baseline.toPandas()
baseline

# COMMAND ----------

baseline.columns.tolist()

# COMMAND ----------

# Create dataframe from the decile data
df = baseline.copy()

# Calculate totals
total_count = df['Count'].sum()
total_count_1s = df['Count_1s'].sum()
total_count_0s = total_count - total_count_1s

# Calculate Count_0s and cumulative metrics
df['Count_0s'] = df['Count'] - df['Count_1s']
df['Cumulative_Count_0s'] = df['Count_0s'].cumsum()
df['Cumulative_Percentage_0s'] = df['Cumulative_Count_0s'] / total_count_0s

# Convert existing percentage_1s to proportion if needed
df['Cumulative_Percentage_1s'] = df['Cumulative_Percentage_1s'] / 100

# KS statistic (already divided by 100 now)
df['KS'] = abs(df['Cumulative_Percentage_1s'] - df['Cumulative_Percentage_0s'])

# Lift
overall_response_rate = total_count_1s / total_count
df['Lift'] = (df['Count_1s'] / df['Count']) / overall_response_rate

# Gain (now divided by 100)
df['Gain'] = df['Cumulative_Count_1s'] / total_count_1s

# Cumulative population %
df['Cumulative_Population_Pct'] = df['Count'].cumsum() / total_count

# --------- CUMULATIVE LIFT ----------
df['Cumulative_Count'] = df['Count'].cumsum()

df['Cumulative_Lift'] = (
    (df['Cumulative_Count_1s'] / df['Cumulative_Count']) /
    overall_response_rate
)

# --------- AUC using trapezoidal rule ----------
auc = 0
for i in range(len(df)):
    
    if i == 0:
        x_diff = df.loc[i, 'Cumulative_Population_Pct']
        y_avg = df.loc[i, 'Cumulative_Percentage_1s'] / 2
    else:
        x_diff = df.loc[i, 'Cumulative_Population_Pct'] - df.loc[i-1, 'Cumulative_Population_Pct']
        y_avg = (df.loc[i, 'Cumulative_Percentage_1s'] + df.loc[i-1, 'Cumulative_Percentage_1s']) / 2
    
    auc += x_diff * y_avg

# Gini
gini = 2 * auc - 1

# KS bin
ks_bin_idx = df['KS'].idxmax()
ks_bin = df.loc[ks_bin_idx, 'decile']
ks_value = df.loc[ks_bin_idx, 'KS']

# --------- Summary ----------
print("="*60)
print("MODEL PERFORMANCE METRICS")
print("="*60)
print(f"AUC (ROC):           {auc:.4f}")
print(f"Gini Coefficient:    {gini:.4f}")
print(f"KS Statistic:        {ks_value:.4f}")
print(f"KS Bin (Decile):     {ks_bin}")
print("="*60)

# --------- Display table ----------
display_df = df[['decile','Count','Count_1s','Percentage_1s','Lift','Cumulative_Lift','Gain','KS']].copy()

display_df = display_df.round(4)

print("\nDecile-wise Metrics:")
print(display_df.to_string(index=False))

# COMMAND ----------

display_df

# COMMAND ----------

# # Calculating Lift from Cumulative Lift

# cum_lift = display_df['Cumulative_Lift']

# decile_lift = []

# for i in range(len(cum_lift)):
#     if i == 0:
#         decile_lift.append(cum_lift[i])
#     else:
#         lift = (i+1)*cum_lift[i] - i*cum_lift[i-1]
#         decile_lift.append(lift)

# df_lift = pd.DataFrame({
#     "Decile": range(1,11),
#     "Cumulative Lift": cum_lift,
#     "Decile Lift": decile_lift
# })

# df_lift

# COMMAND ----------

# Display metrics at KS bin only
print("="*60)
print(f"METRICS AT KS BIN (Decile {ks_bin})")
print("="*60)

ks_bin_metrics = df[df['decile'] == ks_bin].copy()
ks_bin_metrics = ks_bin_metrics[['decile', 'Cumulative_Lift', 'Gain', 'KS']]

for col in ks_bin_metrics.columns:
    value = ks_bin_metrics[col].values[0]
    print(f"{col:30s}: {value:.4f}" if isinstance(value, (int, float)) else f"{col:30s}: {value}")
    
print("="*60)

# COMMAND ----------

# Generate minimum threshold values (10% drop from current values)
print("="*60)
print("MINIMUM THRESHOLD VALUES (10% DROP)")
print("="*60)

# Extract metrics at KS bin
cum_lift_at_ks = ks_bin_metrics['Cumulative_Lift'].values[0]
gain_at_ks = ks_bin_metrics['Gain'].values[0]

# Calculate minimum thresholds (90% of current values)
min_lift_threshold = cum_lift_at_ks * 0.9
min_gain_threshold = gain_at_ks * 0.9
min_ks_threshold = ks_value * 0.9
min_gini_threshold = gini * 0.9
min_auc_threshold = auc * 0.9

# Create a summary dictionary
data = {
    'Metric': ['Cum. Lift (at KS bin)', 'Gain (at KS bin)', 'KS Statistic', 'Gini Coefficient'],
    'Current Value': [cum_lift_at_ks, gain_at_ks, ks_value, gini],
    'Minimum Threshold (10% drop)': [min_lift_threshold, min_gain_threshold, min_ks_threshold, min_gini_threshold]
}

threshold_df = pd.DataFrame(data)
print(threshold_df.to_string(index=False))
print("="*60)

# Also print in a more detailed format
print(f"\nDetailed Threshold Values at KS Bin({ks_bin}):")
print("="*60)
print(f"KS Statistic            : Current = {ks_value:.4f} | Minimum = {min_ks_threshold:.4f}")
print(f"Cum. Lift at KS bin     : Current = {cum_lift_at_ks:.4f} | Minimum = {min_lift_threshold:.4f}")
print(f"Gain at KS bin          : Current = {gain_at_ks:.4f} | Minimum = {min_gain_threshold:.4f}")
print(f"Gini Coefficient        : Current = {gini:.4f} | Minimum = {min_gini_threshold:.4f}")
print(f"AUC Coefficient         : Current = {auc:.4f} | Minimum = {min_auc_threshold:.4f}")
print("="*60)