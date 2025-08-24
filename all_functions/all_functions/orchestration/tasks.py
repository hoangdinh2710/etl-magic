"""
Prefect Tasks for ETL Operations

This module contains individual Prefect tasks that can be composed into flows.
Tasks are designed to be reusable and atomic operations.
"""

import pandas as pd
import os
import time
from pathlib import Path
from typing import Dict, Any, Optional, List
from prefect import task, get_run_logger
from prefect.artifacts import create_table_artifact

from ..database_connector import create_database_engine
from ..data_reader import process_and_extract_data
from ..data_writter import write_dataframe_to_stage_layer, process_data_from_stage_to_prod
from .validation import DataValidator


@task(name="create_database_connection", retries=2, retry_delay_seconds=30)
def create_connection_task(config: Dict[str, Any]) -> Any:
    """Create database engine connection"""
    logger = get_run_logger()
    logger.info(f"Creating database connection for {config.get('database_type', 'unknown')}")
    
    engine = create_database_engine(config)
    if not engine:
        raise ValueError(f"Failed to create database engine for {config}")
    
    logger.info("Database connection created successfully")
    return engine


@task(name="extract_data", retries=2, retry_delay_seconds=60)
def extract_data_task(
    source_engine: Any, 
    table_config: Dict[str, Any],
    intermediate_path: Optional[str] = None
) -> pd.DataFrame:
    """Extract data from source system"""
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    logger.info(f"Starting data extraction for table: {table_name}")
    
    start_time = time.time()
    
    try:
        # Extract data using existing function
        df = process_and_extract_data(source_engine, table_config)
        
        if df is None or df.empty:
            logger.warning(f"No data extracted for table: {table_name}")
            return pd.DataFrame()
        
        # Log extraction stats
        row_count = len(df)
        col_count = len(df.columns)
        logger.info(f"Extracted {row_count:,} rows and {col_count} columns from {table_name}")
        
        # Save to intermediate storage if path provided
        if intermediate_path:
            _save_intermediate_data(df, intermediate_path, table_name, 'extracted')
        
        # Create Prefect artifact for data summary
        create_table_artifact(
            key=f"extraction-summary-{table_name}",
            table={
                "table_name": [table_name],
                "rows_extracted": [row_count],
                "columns": [col_count],
                "extraction_time_seconds": [round(time.time() - start_time, 2)]
            },
            description=f"Data extraction summary for {table_name}"
        )
        
        return df
        
    except Exception as e:
        logger.error(f"Failed to extract data from {table_name}: {str(e)}")
        raise


@task(name="transform_data")
def transform_data_task(
    df: pd.DataFrame,
    table_config: Dict[str, Any],
    intermediate_path: Optional[str] = None
) -> pd.DataFrame:
    """Apply transformations to extracted data"""
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    
    if df.empty:
        logger.warning(f"Skipping transformation for {table_name} - no data to transform")
        return df
    
    logger.info(f"Starting data transformation for table: {table_name}")
    
    transform_config = table_config.get('transform_config', {})
    
    # Apply transformations if configured
    if transform_config:
        # Add custom transformation logic here
        # For now, this is a placeholder for future enhancements
        logger.info(f"Applying transformations for {table_name}")
        
        # Example transformations that could be configured:
        # - Column renaming
        # - Data type conversions  
        # - Calculated fields
        # - Filtering
        # - Aggregations
        
        # Add column list to write config
        if 'write_config' in table_config:
            table_config['write_config']['col_list'] = df.columns.tolist()
    
    # Save transformed data to intermediate storage
    if intermediate_path:
        _save_intermediate_data(df, intermediate_path, table_name, 'transformed')
    
    logger.info(f"Transformation completed for {table_name}")
    return df


@task(name="validate_data")
def validate_data_task(
    df: pd.DataFrame,
    table_config: Dict[str, Any],
    project_config: Dict[str, Any]
) -> Dict[str, Any]:
    """Validate data quality using Great Expectations"""
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    
    if df.empty:
        logger.warning(f"Skipping validation for {table_name} - no data to validate")
        return {"validation_passed": True, "results": {}}
    
    logger.info(f"Starting data validation for table: {table_name}")
    
    # Only run validation if enabled
    if not project_config.get('orchestration', {}).get('enable_data_validation', True):
        logger.info("Data validation disabled - skipping")
        return {"validation_passed": True, "results": {}}
    
    try:
        validator = DataValidator(project_config)
        validation_results = validator.validate_dataframe(df, table_config)
        
        # Log validation summary
        passed = validation_results.get('validation_passed', False)
        status = "PASSED" if passed else "FAILED"
        logger.info(f"Data validation {status} for {table_name}")
        
        # Create Prefect artifact for validation results
        create_table_artifact(
            key=f"validation-results-{table_name}",
            table={
                "table_name": [table_name],
                "validation_status": [status],
                "checks_run": [validation_results.get('checks_run', 0)],
                "checks_passed": [validation_results.get('checks_passed', 0)]
            },
            description=f"Data validation results for {table_name}"
        )
        
        return validation_results
        
    except Exception as e:
        logger.error(f"Data validation failed for {table_name}: {str(e)}")
        # Don't fail the entire flow for validation errors unless critical
        return {"validation_passed": False, "error": str(e)}


@task(name="load_to_staging", retries=2, retry_delay_seconds=60)
def load_staging_task(
    df: pd.DataFrame,
    dest_engine: Any,
    table_config: Dict[str, Any]
) -> bool:
    """Load data to staging layer"""
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    
    if df.empty:
        logger.warning(f"Skipping staging load for {table_name} - no data to load")
        return True
    
    logger.info(f"Loading data to staging for table: {table_name}")
    
    try:
        # Update column list in write config
        if 'write_config' in table_config:
            table_config['write_config']['col_list'] = df.columns.tolist()
        
        # Use existing function to write to staging
        write_dataframe_to_stage_layer(df, dest_engine, table_config)
        
        logger.info(f"Successfully loaded {len(df):,} rows to staging for {table_name}")
        return True
        
    except Exception as e:
        logger.error(f"Failed to load data to staging for {table_name}: {str(e)}")
        raise


@task(name="promote_to_production", retries=2, retry_delay_seconds=60)
def promote_to_prod_task(
    table_config: Dict[str, Any],
    dest_engine: Any
) -> bool:
    """Promote data from staging to production"""
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    
    logger.info(f"Promoting data to production for table: {table_name}")
    
    try:
        # Use existing function to move from staging to prod
        process_data_from_stage_to_prod(table_config, dest_engine)
        
        logger.info(f"Successfully promoted data to production for {table_name}")
        return True
        
    except Exception as e:
        logger.error(f"Failed to promote data to production for {table_name}: {str(e)}")
        raise


@task(name="cleanup_intermediate_data")
def cleanup_task(
    intermediate_path: str,
    table_name: str,
    cleanup_enabled: bool = True
) -> bool:
    """Clean up intermediate data files"""
    logger = get_run_logger()
    
    if not cleanup_enabled:
        logger.info(f"Cleanup disabled for {table_name}")
        return True
    
    try:
        # Clean up intermediate files for this table
        base_path = Path(intermediate_path)
        patterns = [
            f"{table_name}_extracted.*",
            f"{table_name}_transformed.*"
        ]
        
        files_deleted = 0
        for pattern in patterns:
            for file_path in base_path.glob(pattern):
                file_path.unlink()
                files_deleted += 1
        
        if files_deleted > 0:
            logger.info(f"Cleaned up {files_deleted} intermediate files for {table_name}")
        
        return True
        
    except Exception as e:
        logger.warning(f"Failed to cleanup intermediate files for {table_name}: {str(e)}")
        return False


def _save_intermediate_data(
    df: pd.DataFrame, 
    base_path: str, 
    table_name: str, 
    stage: str
) -> None:
    """Save DataFrame to intermediate storage"""
    try:
        path = Path(base_path)
        path.mkdir(parents=True, exist_ok=True)
        
        file_path = path / f"{table_name}_{stage}.parquet"
        df.to_parquet(file_path, compression='snappy', index=False)
        
    except Exception as e:
        logger = get_run_logger()
        logger.warning(f"Failed to save intermediate data for {table_name}_{stage}: {str(e)}")


@task(name="log_performance_metrics")
def log_metrics_task(
    table_name: str,
    metrics: Dict[str, Any]
) -> None:
    """Log performance metrics for monitoring"""
    logger = get_run_logger()
    
    logger.info(f"Performance metrics for {table_name}:")
    for metric, value in metrics.items():
        logger.info(f"  {metric}: {value}")
    
    # Create performance artifact
    create_table_artifact(
        key=f"performance-metrics-{table_name}",
        table={key: [value] for key, value in metrics.items()},
        description=f"Performance metrics for {table_name}"
    )
