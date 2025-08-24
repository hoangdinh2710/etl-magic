"""
Data Validation Module using Great Expectations

This module provides data quality validation capabilities integrated with
Great Expectations for comprehensive data validation.
"""

import pandas as pd
import os
from pathlib import Path
from typing import Dict, Any, List, Optional
from prefect import get_run_logger

try:
    import great_expectations as gx
    from great_expectations.core.batch import RuntimeBatchRequest
    from great_expectations.checkpoint import SimpleCheckpoint
    GX_AVAILABLE = True
except ImportError:
    GX_AVAILABLE = False


class DataValidator:
    """
    Data validation using Great Expectations
    """
    
    def __init__(self, project_config: Dict[str, Any]):
        self.project_config = project_config
        self.project_name = project_config.get('project_name', 'default')
        self.logger = get_run_logger() if hasattr(get_run_logger, '__call__') else None
        
        if not GX_AVAILABLE:
            if self.logger:
                self.logger.warning("Great Expectations not available. Data validation will be limited.")
            return
            
        self._initialize_gx_context()
    
    def _initialize_gx_context(self):
        """Initialize Great Expectations context"""
        try:
            # Set up Great Expectations directory
            gx_dir = Path(f"gx/{self.project_name}")
            gx_dir.mkdir(parents=True, exist_ok=True)
            
            # Initialize or get existing context
            try:
                self.context = gx.get_context(context_root_dir=str(gx_dir))
            except:
                # Create new context if it doesn't exist
                self.context = gx.get_context(
                    context_root_dir=str(gx_dir),
                    cloud_mode=False
                )
                
        except Exception as e:
            if self.logger:
                self.logger.error(f"Failed to initialize Great Expectations context: {e}")
            self.context = None
    
    def validate_dataframe(
        self, 
        df: pd.DataFrame, 
        table_config: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Validate a DataFrame using Great Expectations
        """
        table_name = table_config.get('table_name', 'unknown')
        
        if not GX_AVAILABLE or self.context is None:
            return self._basic_validation(df, table_config)
        
        try:
            return self._gx_validation(df, table_config)
        except Exception as e:
            if self.logger:
                self.logger.error(f"Great Expectations validation failed for {table_name}: {e}")
            # Fallback to basic validation
            return self._basic_validation(df, table_config)
    
    def _gx_validation(self, df: pd.DataFrame, table_config: Dict[str, Any]) -> Dict[str, Any]:
        """Perform validation using Great Expectations"""
        table_name = table_config.get('table_name', 'unknown')
        validation_config = table_config.get('validation_config', {})
        
        # Create or get datasource
        datasource_name = f"{self.project_name}_runtime_datasource"
        try:
            datasource = self.context.get_datasource(datasource_name)
        except:
            datasource = self.context.sources.add_pandas(datasource_name)
        
        # Create data asset
        asset_name = f"{table_name}_asset"
        try:
            data_asset = datasource.get_asset(asset_name)
        except:
            data_asset = datasource.add_dataframe_asset(name=asset_name)
        
        # Create batch request
        batch_request = data_asset.build_batch_request(dataframe=df)
        
        # Create or get expectation suite
        suite_name = validation_config.get('suite_name', f"{table_name}_suite")
        try:
            suite = self.context.get_expectation_suite(suite_name)
        except:
            suite = self.context.add_expectation_suite(suite_name)
            self._add_default_expectations(suite, df, validation_config)
        
        # Run validation
        validator = self.context.get_validator(
            batch_request=batch_request,
            expectation_suite=suite
        )
        
        validation_result = validator.validate()
        
        # Process results
        results = {
            'validation_passed': validation_result.success,
            'checks_run': len(validation_result.results),
            'checks_passed': sum(1 for result in validation_result.results if result.success),
            'gx_result': validation_result
        }
        
        if self.logger:
            status = "PASSED" if results['validation_passed'] else "FAILED"
            self.logger.info(
                f"GX Validation {status}: {results['checks_passed']}/{results['checks_run']} checks passed"
            )
        
        return results
    
    def _add_default_expectations(
        self, 
        suite, 
        df: pd.DataFrame, 
        validation_config: Dict[str, Any]
    ):
        """Add default expectations to the suite"""
        
        # Basic expectations for all tables
        suite.add_expectation(
            gx.expectations.ExpectTableRowCountToBeBetween(
                min_value=1 if not validation_config.get('allow_empty', False) else 0,
                max_value=None
            )
        )
        
        # Column-specific expectations
        for column in df.columns:
            column_str = str(column)
            
            # Expect column to exist
            suite.add_expectation(
                gx.expectations.ExpectColumnToExist(column=column_str)
            )
            
            # Check for null values based on config
            null_config = validation_config.get('null_checks', {})
            if column_str in null_config:
                if not null_config[column_str]:  # Column should not have nulls
                    suite.add_expectation(
                        gx.expectations.ExpectColumnValuesToNotBeNull(column=column_str)
                    )
            
            # Data type expectations
            dtype_config = validation_config.get('data_types', {})
            if column_str in dtype_config:
                expected_type = dtype_config[column_str]
                if expected_type in ['int', 'integer']:
                    suite.add_expectation(
                        gx.expectations.ExpectColumnValuesToBeOfType(
                            column=column_str, type_="int"
                        )
                    )
                elif expected_type in ['float', 'numeric']:
                    suite.add_expectation(
                        gx.expectations.ExpectColumnValuesToBeOfType(
                            column=column_str, type_="float"
                        )
                    )
        
        # Range checks for numeric columns
        range_config = validation_config.get('range_checks', {})
        for column, ranges in range_config.items():
            if column in df.columns and pd.api.types.is_numeric_dtype(df[column]):
                suite.add_expectation(
                    gx.expectations.ExpectColumnValuesToBeBetween(
                        column=column,
                        min_value=ranges.get('min'),
                        max_value=ranges.get('max')
                    )
                )
    
    def _basic_validation(self, df: pd.DataFrame, table_config: Dict[str, Any]) -> Dict[str, Any]:
        """Perform basic validation without Great Expectations"""
        table_name = table_config.get('table_name', 'unknown')
        validation_config = table_config.get('validation_config', {})
        
        checks_run = 0
        checks_passed = 0
        issues = []
        
        # Check 1: Row count
        checks_run += 1
        min_rows = validation_config.get('min_rows', 1)
        if len(df) >= min_rows:
            checks_passed += 1
        else:
            issues.append(f"Row count {len(df)} is below minimum {min_rows}")
        
        # Check 2: Required columns
        required_cols = validation_config.get('required_columns', [])
        for col in required_cols:
            checks_run += 1
            if col in df.columns:
                checks_passed += 1
            else:
                issues.append(f"Required column '{col}' is missing")
        
        # Check 3: Null checks
        null_checks = validation_config.get('null_checks', {})
        for col, allow_nulls in null_checks.items():
            if col in df.columns:
                checks_run += 1
                null_count = df[col].isnull().sum()
                if allow_nulls or null_count == 0:
                    checks_passed += 1
                else:
                    issues.append(f"Column '{col}' has {null_count} null values")
        
        # Check 4: Data types
        dtype_checks = validation_config.get('data_types', {})
        for col, expected_type in dtype_checks.items():
            if col in df.columns:
                checks_run += 1
                actual_type = str(df[col].dtype)
                if self._check_data_type(actual_type, expected_type):
                    checks_passed += 1
                else:
                    issues.append(f"Column '{col}' has type {actual_type}, expected {expected_type}")
        
        validation_passed = len(issues) == 0
        
        if self.logger:
            status = "PASSED" if validation_passed else "FAILED"
            self.logger.info(f"Basic validation {status}: {checks_passed}/{checks_run} checks passed")
            if issues:
                for issue in issues:
                    self.logger.warning(f"Validation issue: {issue}")
        
        return {
            'validation_passed': validation_passed,
            'checks_run': checks_run,
            'checks_passed': checks_passed,
            'issues': issues
        }
    
    def _check_data_type(self, actual: str, expected: str) -> bool:
        """Check if actual data type matches expected type"""
        type_mapping = {
            'int': ['int64', 'int32', 'int16', 'int8'],
            'integer': ['int64', 'int32', 'int16', 'int8'],
            'float': ['float64', 'float32'],
            'numeric': ['float64', 'float32', 'int64', 'int32'],
            'string': ['object', 'string'],
            'datetime': ['datetime64[ns]', 'datetime64'],
            'bool': ['bool']
        }
        
        expected_types = type_mapping.get(expected.lower(), [expected])
        return actual in expected_types
    
    def create_validation_suite(
        self, 
        table_name: str, 
        sample_df: pd.DataFrame,
        validation_config: Dict[str, Any]
    ) -> bool:
        """Create a new validation suite for a table"""
        if not GX_AVAILABLE or self.context is None:
            if self.logger:
                self.logger.warning("Cannot create validation suite - Great Expectations not available")
            return False
        
        try:
            suite_name = f"{table_name}_suite"
            suite = self.context.add_expectation_suite(suite_name)
            self._add_default_expectations(suite, sample_df, validation_config)
            
            if self.logger:
                self.logger.info(f"Created validation suite: {suite_name}")
            return True
            
        except Exception as e:
            if self.logger:
                self.logger.error(f"Failed to create validation suite for {table_name}: {e}")
            return False
