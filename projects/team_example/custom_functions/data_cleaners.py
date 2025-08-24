"""
Custom Data Cleaning Functions for Team Example

These functions handle data cleaning specific to Team Example's data sources.
They can be imported and used in project-specific ETL flows.
"""

import pandas as pd
import numpy as np
from typing import Optional, Dict, Any


def clean_sales_data(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """
    Clean sales data specific to Team Example's data source.
    
    Args:
        df: Input DataFrame with sales data
        config: Optional configuration for cleaning rules
        
    Returns:
        Cleaned DataFrame
    """
    if df.empty:
        return df
    
    # Make a copy to avoid modifying original
    df_clean = df.copy()
    
    # Remove duplicate rows
    df_clean = df_clean.drop_duplicates()
    
    # Clean transaction amounts (remove negative values, outliers)
    if 'transaction_amount' in df_clean.columns:
        # Remove negative amounts
        df_clean = df_clean[df_clean['transaction_amount'] >= 0]
        
        # Remove outliers (amounts > 3 standard deviations)
        mean_amount = df_clean['transaction_amount'].mean()
        std_amount = df_clean['transaction_amount'].std()
        upper_limit = mean_amount + (3 * std_amount)
        df_clean = df_clean[df_clean['transaction_amount'] <= upper_limit]
    
    # Clean customer IDs (remove nulls, ensure proper format)
    if 'customer_id' in df_clean.columns:
        df_clean = df_clean.dropna(subset=['customer_id'])
        # Ensure customer_id is numeric
        df_clean['customer_id'] = pd.to_numeric(df_clean['customer_id'], errors='coerce')
        df_clean = df_clean.dropna(subset=['customer_id'])
    
    # Clean dates
    if 'transaction_date' in df_clean.columns:
        df_clean['transaction_date'] = pd.to_datetime(df_clean['transaction_date'], errors='coerce')
        df_clean = df_clean.dropna(subset=['transaction_date'])
    
    # Remove rows with all null values
    df_clean = df_clean.dropna(how='all')
    
    return df_clean


def clean_customer_data(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """
    Clean customer data specific to Team Example's data source.
    
    Args:
        df: Input DataFrame with customer data
        config: Optional configuration for cleaning rules
        
    Returns:
        Cleaned DataFrame
    """
    if df.empty:
        return df
    
    df_clean = df.copy()
    
    # Remove duplicates
    df_clean = df_clean.drop_duplicates()
    
    # Clean email addresses
    if 'email' in df_clean.columns:
        # Remove invalid email formats
        email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        df_clean = df_clean[df_clean['email'].str.match(email_pattern, na=False)]
    
    # Clean phone numbers
    if 'phone_number' in df_clean.columns:
        # Remove non-numeric characters
        df_clean['phone_number'] = df_clean['phone_number'].str.replace(r'[^\d]', '', regex=True)
        # Remove rows with invalid phone numbers (less than 10 digits)
        df_clean = df_clean[df_clean['phone_number'].str.len() >= 10]
    
    # Clean names
    if 'first_name' in df_clean.columns:
        df_clean['first_name'] = df_clean['first_name'].str.strip().str.title()
        df_clean = df_clean[df_clean['first_name'].str.len() > 0]
    
    if 'last_name' in df_clean.columns:
        df_clean['last_name'] = df_clean['last_name'].str.strip().str.title()
        df_clean = df_clean[df_clean['last_name'].str.len() > 0]
    
    # Remove rows with all null values
    df_clean = df_clean.dropna(how='all')
    
    return df_clean


def clean_product_data(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """
    Clean product data specific to Team Example's data source.
    
    Args:
        df: Input DataFrame with product data
        config: Optional configuration for cleaning rules
        
    Returns:
        Cleaned DataFrame
    """
    if df.empty:
        return df
    
    df_clean = df.copy()
    
    # Remove duplicates
    df_clean = df_clean.drop_duplicates()
    
    # Clean product names
    if 'product_name' in df_clean.columns:
        df_clean['product_name'] = df_clean['product_name'].str.strip()
        df_clean = df_clean[df_clean['product_name'].str.len() > 0]
    
    # Clean prices
    if 'price' in df_clean.columns:
        df_clean['price'] = pd.to_numeric(df_clean['price'], errors='coerce')
        df_clean = df_clean[df_clean['price'] >= 0]
    
    # Clean categories
    if 'category' in df_clean.columns:
        df_clean['category'] = df_clean['category'].str.strip().str.title()
        # Replace null categories with 'Uncategorized'
        df_clean['category'] = df_clean['category'].fillna('Uncategorized')
    
    # Remove rows with all null values
    df_clean = df_clean.dropna(how='all')
    
    return df_clean

