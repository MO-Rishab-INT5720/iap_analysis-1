# Databricks notebook source
from sklearn.metrics import roc_auc_score

# COMMAND ----------

import pandas as pd
from sklearn.metrics import roc_auc_score

# Calculate model metrics for each month
def calculate_metrics(df, target_col='isconverted', decile_col='decile_prob'):
    
    metrics = []
    
    total_positives = df[target_col].sum()
    total_negatives = len(df) - total_positives
    total_records = len(df)

    cum_positives = 0
    cum_negatives = 0
    cum_records = 0

    for decile in sorted(df[decile_col].unique()):
        
        decile_df = df[df[decile_col] == decile]

        decile_count = len(decile_df)
        decile_positives = decile_df[target_col].sum()
        decile_negatives = decile_count - decile_positives

        cum_positives += decile_positives
        cum_negatives += decile_negatives
        cum_records += decile_count

        # Decile Lift
        lift = (
            (decile_positives / decile_count) /
            (total_positives / total_records)
            if decile_count > 0 and total_positives > 0 else 0
        )

        # Cumulative Lift
        cumulative_lift = (
            (cum_positives / cum_records) /
            (total_positives / total_records)
            if cum_records > 0 and total_positives > 0 else 0
        )

        # Gain (now divided by 100)
        gain = (cum_positives / total_positives) if total_positives > 0 else 0

        # TPR / FPR
        tpr = cum_positives / total_positives if total_positives > 0 else 0
        fpr = cum_negatives / total_negatives if total_negatives > 0 else 0

        # KS (now divided by 100 automatically because not multiplied)
        ks = abs(tpr - fpr)

        metrics.append({
            'Decile': int(decile),
            'Count': decile_count,
            'Positives': int(decile_positives),
            'Negatives': int(decile_negatives),
            'Lift(Decilewise)': round(lift, 3),
            'Cumulative Lift': round(cumulative_lift, 3),
            'Gain': round(gain, 4),
            'KS': round(ks, 4),
            'TPR': round(tpr, 4),
            'FPR': round(fpr, 4)
        })

    metrics_df = pd.DataFrame(metrics)

    ks_bin = metrics_df.loc[metrics_df['KS'].idxmax(), 'Decile']
    max_ks = metrics_df['KS'].max()

    # Gini calculation
    gini = (2 * metrics_df['Gain'].sum() / 10) - 1

    return metrics_df, ks_bin, max_ks, gini

# COMMAND ----------

# Calculate metrics for each month
def calculate_monthly_metrics(df):

    results = []

    for month, month_df in df.groupby('Month'):

        month_df_sorted = month_df.sort_values(
            'model_prob',
            ascending=False
        ).reset_index(drop=True)

        metrics_df, ks_bin, max_ks, gini = calculate_metrics(month_df_sorted)

        auc_score = roc_auc_score(
            month_df_sorted['isconverted'],
            month_df_sorted['model_prob']
        )

        lift_at_ks_bin = metrics_df.loc[
            metrics_df['Decile'] == ks_bin,
            'Lift(Decilewise)'
        ].values[0]

        cum_lift_at_ks_bin = metrics_df.loc[
            metrics_df['Decile'] == 2,
            'Cumulative Lift'
        ].values[0]

        gain_at_ks_bin = metrics_df.loc[
            metrics_df['Decile'] == ks_bin,
            'Gain'
        ].values[0]

        results.append({
            'Month': month,
            'AUC': round(auc_score, 4),
            'Lift (at KS Bin)': lift_at_ks_bin,
            'Cumulative Lift (at KS Bin)': cum_lift_at_ks_bin,
            'Gain (at KS Bin)': gain_at_ks_bin,
            'KS Statistic': max_ks,
            'KS Bin': ks_bin,
            'Gini': round(gini, 4),
            'Total Records': len(month_df_sorted),
            'Total Conversions': month_df_sorted['isconverted'].sum(),
            'Conversion Rate': round(month_df_sorted['isconverted'].mean(), 4),
            'Product': 'Commodity'
        })

    return pd.DataFrame(results)