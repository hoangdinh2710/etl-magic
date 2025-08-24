"""
Custom Data Validation Functions for Team Example

These functions handle data validation specific to Team Example's data quality requirements.
They can be imported and used in project-specific ETL flows.
"""

import pandas as pd
import numpy as np
from typing import Optional, Dict, Any, List, Tuple


def validate_sales_rules(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Validate sales data according to Team Example's business rules.
    
    Args:
        df: Input DataFrame with sales data
        config: Optional configuration for validation rules
        
    Returns:
        Dictionary with validation results
    """
    validation_results = {
        'validation_passed': True,
        'checks_run': 0,
        'checks_passed': 0,
        'checks_failed': 0,
        'failed_checks': [],
        'data_quality_score': 0.0
    }
    
    if df.empty:
        validation_results['validation_passed'] = False
        validation_results['failed_checks'].append('Empty dataset')
        return validation_results
    
    total_checks = 0
    passed_checks = 0
    
    # Check 1: Transaction amounts are positive
    total_checks += 1
    if 'transaction_amount' in df.columns:
        negative_amounts = df[df['transaction_amount'] < 0]
        if len(negative_amounts) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(negative_amounts)} negative transaction amounts')
    
    # Check 2: Customer IDs are not null
    total_checks += 1
    if 'customer_id' in df.columns:
        null_customer_ids = df[df['customer_id'].isna()]
        if len(null_customer_ids) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(null_customer_ids)} null customer IDs')
    
    # Check 3: Transaction dates are valid
    total_checks += 1
    if 'transaction_date' in df.columns:
        invalid_dates = df[df['transaction_date'].isna()]
        if len(invalid_dates) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(invalid_dates)} invalid transaction dates')
    
    # Check 4: No duplicate transactions
    total_checks += 1
    if 'transaction_id' in df.columns:
        duplicates = df[df.duplicated(subset=['transaction_id'])]
        if len(duplicates) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(duplicates)} duplicate transactions')
    
    # Check 5: Reasonable transaction amounts (not outliers)
    total_checks += 1
    if 'transaction_amount' in df.columns:
        mean_amount = df['transaction_amount'].mean()
        std_amount = df['transaction_amount'].std()
        upper_limit = mean_amount + (3 * std_amount)
        outliers = df[df['transaction_amount'] > upper_limit]
        if len(outliers) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(outliers)} outlier transaction amounts')
    
    # Calculate results
    validation_results['checks_run'] = total_checks
    validation_results['checks_passed'] = passed_checks
    validation_results['checks_failed'] = total_checks - passed_checks
    validation_results['data_quality_score'] = (passed_checks / total_checks) * 100
    validation_results['validation_passed'] = passed_checks == total_checks
    
    return validation_results


def validate_customer_rules(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Validate customer data according to Team Example's business rules.
    
    Args:
        df: Input DataFrame with customer data
        config: Optional configuration for validation rules
        
    Returns:
        Dictionary with validation results
    """
    validation_results = {
        'validation_passed': True,
        'checks_run': 0,
        'checks_passed': 0,
        'checks_failed': 0,
        'failed_checks': [],
        'data_quality_score': 0.0
    }
    
    if df.empty:
        validation_results['validation_passed'] = False
        validation_results['failed_checks'].append('Empty dataset')
        return validation_results
    
    total_checks = 0
    passed_checks = 0
    
    # Check 1: Customer IDs are unique
    total_checks += 1
    if 'customer_id' in df.columns:
        duplicates = df[df.duplicated(subset=['customer_id'])]
        if len(duplicates) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(duplicates)} duplicate customer IDs')
    
    # Check 2: Email addresses are valid format
    total_checks += 1
    if 'email' in df.columns:
        import re
        email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        invalid_emails = df[~df['email'].str.match(email_pattern, na=False)]
        if len(invalid_emails) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(invalid_emails)} invalid email formats')
    
    # Check 3: Phone numbers are valid length
    total_checks += 1
    if 'phone_number' in df.columns:
        invalid_phones = df[df['phone_number'].str.len() < 10]
        if len(invalid_phones) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(invalid_phones)} invalid phone numbers')
    
    # Check 4: Names are not empty
    total_checks += 1
    if 'first_name' in df.columns:
        empty_names = df[df['first_name'].str.strip() == '']
        if len(empty_names) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(empty_names)} empty first names')
    
    # Check 5: Required fields are not null
    total_checks += 1
    required_fields = ['customer_id', 'first_name', 'last_name']
    missing_required = df[df[required_fields].isna().any(axis=1)]
    if len(missing_required) == 0:
        passed_checks += 1
    else:
        validation_results['failed_checks'].append(f'Found {len(missing_required)} records with missing required fields')
    
    # Calculate results
    validation_results['checks_run'] = total_checks
    validation_results['checks_passed'] = passed_checks
    validation_results['checks_failed'] = total_checks - passed_checks
    validation_results['data_quality_score'] = (passed_checks / total_checks) * 100
    validation_results['validation_passed'] = passed_checks == total_checks
    
    return validation_results


def validate_product_rules(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Validate product data according to Team Example's business rules.
    
    Args:
        df: Input DataFrame with product data
        config: Optional configuration for validation rules
        
    Returns:
        Dictionary with validation results
    """
    validation_results = {
        'validation_passed': True,
        'checks_run': 0,
        'checks_passed': 0,
        'checks_failed': 0,
        'failed_checks': [],
        'data_quality_score': 0.0
    }
    
    if df.empty:
        validation_results['validation_passed'] = False
        validation_results['failed_checks'].append('Empty dataset')
        return validation_results
    
    total_checks = 0
    passed_checks = 0
    
    # Check 1: Product IDs are unique
    total_checks += 1
    if 'product_id' in df.columns:
        duplicates = df[df.duplicated(subset=['product_id'])]
        if len(duplicates) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(duplicates)} duplicate product IDs')
    
    # Check 2: Product names are not empty
    total_checks += 1
    if 'product_name' in df.columns:
        empty_names = df[df['product_name'].str.strip() == '']
        if len(empty_names) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(empty_names)} empty product names')
    
    # Check 3: Prices are positive
    total_checks += 1
    if 'price' in df.columns:
        negative_prices = df[df['price'] < 0]
        if len(negative_prices) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(negative_prices)} negative prices')
    
    # Check 4: Categories are valid
    total_checks += 1
    if 'category' in df.columns:
        valid_categories = ['Electronics', 'Clothing', 'Food & Beverage', 'Home & Garden', 'Sports & Recreation']
        invalid_categories = df[~df['category'].isin(valid_categories)]
        if len(invalid_categories) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(invalid_categories)} invalid categories')
    
    # Check 5: Product codes follow pattern
    total_checks += 1
    if 'product_code' in df.columns:
        # Example: product codes should be 8 characters
        invalid_codes = df[df['product_code'].str.len() != 8]
        if len(invalid_codes) == 0:
            passed_checks += 1
        else:
            validation_results['failed_checks'].append(f'Found {len(invalid_codes)} invalid product codes')
    
    # Calculate results
    validation_results['checks_run'] = total_checks
    validation_results['checks_passed'] = passed_checks
    validation_results['checks_failed'] = total_checks - passed_checks
    validation_results['data_quality_score'] = (passed_checks / total_checks) * 100
    validation_results['validation_passed'] = passed_checks == total_checks
    
    return validation_results


def comprehensive_validation(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    Run comprehensive validation across all data types.
    
    Args:
        df: Input DataFrame
        config: Optional configuration for validation rules
        
    Returns:
        Dictionary with comprehensive validation results
    """
    validation_results = {
        'overall_passed': True,
        'total_checks': 0,
        'total_passed': 0,
        'total_failed': 0,
        'validation_details': {},
        'overall_score': 0.0
    }
    
    # Run specific validations based on data content
    if 'transaction_amount' in df.columns:
        sales_validation = validate_sales_rules(df, config)
        validation_results['validation_details']['sales'] = sales_validation
        validation_results['total_checks'] += sales_validation['checks_run']
        validation_results['total_passed'] += sales_validation['checks_passed']
        validation_results['total_failed'] += sales_validation['checks_failed']
    
    if 'customer_id' in df.columns and 'first_name' in df.columns:
        customer_validation = validate_customer_rules(df, config)
        validation_results['validation_details']['customer'] = customer_validation
        validation_results['total_checks'] += customer_validation['checks_run']
        validation_results['total_passed'] += customer_validation['checks_passed']
        validation_results['total_failed'] += customer_validation['checks_failed']
    
    if 'product_id' in df.columns:
        product_validation = validate_product_rules(df, config)
        validation_results['validation_details']['product'] = product_validation
        validation_results['total_checks'] += product_validation['checks_run']
        validation_results['total_passed'] += product_validation['checks_passed']
        validation_results['total_failed'] += product_validation['checks_failed']
    
    # Calculate overall results
    if validation_results['total_checks'] > 0:
        validation_results['overall_score'] = (validation_results['total_passed'] / validation_results['total_checks']) * 100
        validation_results['overall_passed'] = validation_results['total_failed'] == 0
    
    return validation_results

