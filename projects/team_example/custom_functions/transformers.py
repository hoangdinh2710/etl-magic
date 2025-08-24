"""
Custom Data Transformation Functions for Team Example

These functions handle data transformations specific to Team Example's business rules.
They can be imported and used in project-specific ETL flows.
"""

import pandas as pd
import numpy as np
from typing import Optional, Dict, Any, List


def transform_financial_data(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """
    Transform financial data according to Team Example's business rules.
    
    Args:
        df: Input DataFrame with financial data
        config: Optional configuration for transformation rules
        
    Returns:
        Transformed DataFrame
    """
    if df.empty:
        return df
    
    df_transformed = df.copy()
    
    # Calculate derived fields
    if all(col in df_transformed.columns for col in ['quantity', 'unit_price']):
        df_transformed['total_amount'] = df_transformed['quantity'] * df_transformed['unit_price']
    
    if all(col in df_transformed.columns for col in ['total_amount', 'discount_percentage']):
        df_transformed['discount_amount'] = df_transformed['total_amount'] * (df_transformed['discount_percentage'] / 100)
        df_transformed['final_amount'] = df_transformed['total_amount'] - df_transformed['discount_amount']
    
    # Add fiscal year and quarter
    if 'transaction_date' in df_transformed.columns:
        df_transformed['fiscal_year'] = df_transformed['transaction_date'].dt.year
        df_transformed['fiscal_quarter'] = df_transformed['transaction_date'].dt.quarter
        df_transformed['fiscal_month'] = df_transformed['transaction_date'].dt.month
    
    # Add business day indicator
    if 'transaction_date' in df_transformed.columns:
        df_transformed['is_business_day'] = df_transformed['transaction_date'].dt.dayofweek < 5
    
    # Add time-based categories
    if 'transaction_date' in df_transformed.columns:
        df_transformed['time_of_day'] = df_transformed['transaction_date'].dt.hour.apply(
            lambda x: 'Morning' if 6 <= x < 12 else 'Afternoon' if 12 <= x < 18 else 'Evening' if 18 <= x < 22 else 'Night'
        )
    
    return df_transformed


def apply_business_rules(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """
    Apply Team Example's specific business rules to the data.
    
    Args:
        df: Input DataFrame
        config: Optional configuration for business rules
        
    Returns:
        DataFrame with business rules applied
    """
    if df.empty:
        return df
    
    df_rules = df.copy()
    
    # Apply customer tier classification
    if 'total_purchases' in df_rules.columns:
        df_rules['customer_tier'] = df_rules['total_purchases'].apply(
            lambda x: 'Platinum' if x >= 10000 else 'Gold' if x >= 5000 else 'Silver' if x >= 1000 else 'Bronze'
        )
    
    # Apply product category mapping
    if 'product_code' in df_rules.columns:
        # Example business rule: map product codes to categories
        product_mapping = {
            'ELEC': 'Electronics',
            'CLTH': 'Clothing',
            'FOOD': 'Food & Beverage',
            'HOME': 'Home & Garden',
            'SPRT': 'Sports & Recreation'
        }
        df_rules['product_category'] = df_rules['product_code'].str[:4].map(product_mapping)
    
    # Apply regional classifications
    if 'postal_code' in df_rules.columns:
        # Example: classify regions based on postal code patterns
        df_rules['region'] = df_rules['postal_code'].str[:2].apply(
            lambda x: 'North' if x in ['10', '11', '12'] else 'South' if x in ['20', '21', '22'] else 'Central'
        )
    
    # Apply seasonal classifications
    if 'transaction_date' in df_rules.columns:
        month = df_rules['transaction_date'].dt.month
        df_rules['season'] = month.apply(
            lambda x: 'Spring' if 3 <= x <= 5 else 'Summer' if 6 <= x <= 8 else 'Fall' if 9 <= x <= 11 else 'Winter'
        )
    
    return df_rules


def calculate_metrics(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """
    Calculate business metrics specific to Team Example.
    
    Args:
        df: Input DataFrame
        config: Optional configuration for metric calculations
        
    Returns:
        DataFrame with calculated metrics
    """
    if df.empty:
        return df
    
    df_metrics = df.copy()
    
    # Calculate customer lifetime value (CLV)
    if all(col in df_metrics.columns for col in ['customer_id', 'total_amount']):
        clv_by_customer = df_metrics.groupby('customer_id')['total_amount'].sum()
        df_metrics['customer_lifetime_value'] = df_metrics['customer_id'].map(clv_by_customer)
    
    # Calculate average order value
    if all(col in df_metrics.columns for col in ['order_id', 'total_amount']):
        avg_order_value = df_metrics.groupby('order_id')['total_amount'].sum().mean()
        df_metrics['avg_order_value'] = avg_order_value
    
    # Calculate days since last purchase
    if all(col in df_metrics.columns for col in ['customer_id', 'transaction_date']):
        latest_purchase = df_metrics.groupby('customer_id')['transaction_date'].max()
        df_metrics['days_since_last_purchase'] = (
            pd.Timestamp.now() - df_metrics['customer_id'].map(latest_purchase)
        ).dt.days
    
    # Calculate purchase frequency
    if all(col in df_metrics.columns for col in ['customer_id', 'transaction_date']):
        purchase_frequency = df_metrics.groupby('customer_id')['transaction_date'].count()
        df_metrics['purchase_frequency'] = df_metrics['customer_id'].map(purchase_frequency)
    
    return df_metrics


def apply_data_quality_rules(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """
    Apply data quality rules specific to Team Example's data standards.
    
    Args:
        df: Input DataFrame
        config: Optional configuration for quality rules
        
    Returns:
        DataFrame with quality rules applied
    """
    if df.empty:
        return df
    
    df_quality = df.copy()
    
    # Standardize text fields
    text_columns = df_quality.select_dtypes(include=['object']).columns
    for col in text_columns:
        if col in df_quality.columns:
            df_quality[col] = df_quality[col].astype(str).str.strip()
    
    # Ensure numeric fields are properly formatted
    numeric_columns = ['quantity', 'unit_price', 'total_amount']
    for col in numeric_columns:
        if col in df_quality.columns:
            df_quality[col] = pd.to_numeric(df_quality[col], errors='coerce')
    
    # Add data quality indicators
    df_quality['has_complete_data'] = df_quality.notna().all(axis=1)
    df_quality['missing_fields_count'] = df_quality.isna().sum(axis=1)
    
    return df_quality

