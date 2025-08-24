"""
Prefect Flows for ETL Orchestration

This module contains pre-built Prefect flows for common ETL patterns.
Flows orchestrate the execution of tasks with proper error handling,
retries, and monitoring.
"""

import time
import pandas as pd
from pathlib import Path
from typing import Dict, Any, List, Optional
from prefect import flow, get_run_logger
from prefect.task_runners import SequentialTaskRunner, ConcurrentTaskRunner
from prefect.artifacts import create_markdown_artifact

from .tasks import (
    create_connection_task,
    extract_data_task,
    transform_data_task,
    validate_data_task,
    load_staging_task,
    promote_to_prod_task,
    cleanup_task,
    log_metrics_task
)
from .config_manager import ConfigManager


@flow(
    name="Standard ETL Flow",
    description="Standard ETL pattern: Extract → Transform → Validate → Load → Promote",
    version="1.0.0"
)
def standard_etl_flow(
    project_path: str,
    table_names: Optional[List[str]] = None,
    skip_validation: bool = False,
    skip_cleanup: bool = False
) -> Dict[str, Any]:
    """
    Standard ETL flow that processes tables through the complete pipeline:
    Extract → Transform → Validate → Load to Staging → Promote to Production → Cleanup
    
    Args:
        project_path: Path to the project configuration directory
        table_names: Optional list of specific tables to process
        skip_validation: Skip data validation step
        skip_cleanup: Skip cleanup of intermediate files
    
    Returns:
        Dictionary with processing results and metrics
    """
    logger = get_run_logger()
    logger.info(f"Starting Standard ETL Flow for project: {project_path}")
    
    # Load configuration
    config_manager = ConfigManager(project_path)
    project_config = config_manager.get_project_config()
    full_config = config_manager.get_full_config()
    storage_config = config_manager.get_storage_config()
    
    # Set task runner based on configuration
    task_runner_type = project_config.task_runner
    if task_runner_type == "concurrent":
        logger.info("Using ConcurrentTaskRunner for parallel execution")
    else:
        logger.info("Using SequentialTaskRunner for sequential execution")
    
    # Create database connections
    source_engine = create_connection_task(full_config['source_config'])
    dest_engine = create_connection_task(full_config['dest_config'])
    
    # Get tables to process
    all_tables = config_manager.get_table_configs()
    if table_names:
        tables_to_process = [t for t in all_tables if t.table_name in table_names]
        logger.info(f"Processing specific tables: {table_names}")
    else:
        tables_to_process = all_tables
        logger.info(f"Processing all configured tables: {[t.table_name for t in tables_to_process]}")
    
    # Track results
    results = {
        'project_name': project_config.job_name,
        'tables_processed': 0,
        'tables_succeeded': 0,
        'tables_failed': 0,
        'failed_tables': [],
        'processing_times': {},
        'validation_results': {}
    }
    
    # Process each table
    for table_config_obj in tables_to_process:
        table_name = table_config_obj.table_name
        table_config = table_config_obj.dict()
        
        logger.info(f"Processing table: {table_name}")
        start_time = time.time()
        
        try:
            # Extract data
            df = extract_data_task(
                source_engine=source_engine,
                table_config=table_config,
                intermediate_path=storage_config.get('intermediate_path')
            )
            
            # Transform data
            df_transformed = transform_data_task(
                df=df,
                table_config=table_config,
                intermediate_path=storage_config.get('intermediate_path')
            )
            
            # Validate data (if enabled and not skipped)
            validation_results = {"validation_passed": True}
            if not skip_validation and project_config.enable_data_validation:
                validation_results = validate_data_task(
                    df=df_transformed,
                    table_config=table_config,
                    project_config=full_config
                )
                results['validation_results'][table_name] = validation_results
            
            # Load to staging
            staging_success = load_staging_task(
                df=df_transformed,
                dest_engine=dest_engine,
                table_config=table_config
            )
            
            # Promote to production (if staging was successful)
            if staging_success:
                prod_success = promote_to_prod_task(
                    table_config=table_config,
                    dest_engine=dest_engine
                )
            
            # Cleanup intermediate files
            if not skip_cleanup and storage_config.get('cleanup_intermediate', True):
                cleanup_task(
                    intermediate_path=storage_config.get('intermediate_path', ''),
                    table_name=table_name,
                    cleanup_enabled=True
                )
            
            # Record success
            processing_time = time.time() - start_time
            results['tables_succeeded'] += 1
            results['processing_times'][table_name] = round(processing_time, 2)
            
            # Log performance metrics
            log_metrics_task(
                table_name=table_name,
                metrics={
                    'processing_time_seconds': round(processing_time, 2),
                    'rows_processed': len(df_transformed) if not df_transformed.empty else 0,
                    'validation_passed': validation_results.get('validation_passed', True)
                }
            )
            
            logger.info(f"Successfully processed table {table_name} in {processing_time:.2f} seconds")
            
        except Exception as e:
            logger.error(f"Failed to process table {table_name}: {str(e)}")
            results['tables_failed'] += 1
            results['failed_tables'].append({
                'table_name': table_name,
                'error': str(e)
            })
        
        results['tables_processed'] += 1
    
    # Create summary artifact
    _create_flow_summary_artifact(results, project_config.job_name)
    
    # Dispose database connections
    if source_engine:
        source_engine.dispose()
    if dest_engine:
        dest_engine.dispose()
    
    logger.info("Standard ETL Flow completed")
    return results


@flow(
    name="SQL to Parquet Flow",
    description="Extract data from SQL and save as Parquet files",
    version="1.0.0"
)
def sql_to_parquet_flow(
    project_path: str,
    table_names: Optional[List[str]] = None,
    output_path: Optional[str] = None
) -> Dict[str, Any]:
    """
    Extract data from SQL databases and save as Parquet files.
    Useful for data archival or creating data snapshots.
    
    Args:
        project_path: Path to the project configuration directory
        table_names: Optional list of specific tables to process
        output_path: Optional custom output path for Parquet files
    
    Returns:
        Dictionary with extraction results and file paths
    """
    logger = get_run_logger()
    logger.info(f"Starting SQL to Parquet Flow for project: {project_path}")
    
    # Load configuration
    config_manager = ConfigManager(project_path)
    project_config = config_manager.get_project_config()
    full_config = config_manager.get_full_config()
    storage_config = config_manager.get_storage_config()
    
    # Set output path
    if not output_path:
        output_path = storage_config.get('intermediate_path', f"data/parquet/{project_config.job_name}")
    
    # Create source connection
    source_engine = create_connection_task(full_config['source_config'])
    
    # Get tables to process
    all_tables = config_manager.get_table_configs()
    if table_names:
        tables_to_process = [t for t in all_tables if t.table_name in table_names]
    else:
        tables_to_process = all_tables
    
    results = {
        'project_name': project_config.job_name,
        'output_path': output_path,
        'files_created': [],
        'tables_processed': 0,
        'total_rows': 0
    }
    
    # Process each table
    for table_config_obj in tables_to_process:
        table_name = table_config_obj.table_name
        table_config = table_config_obj.dict()
        
        try:
            # Extract data
            df = extract_data_task(
                source_engine=source_engine,
                table_config=table_config,
                intermediate_path=None  # Don't save to intermediate storage
            )
            
            # Save as Parquet
            if not df.empty:
                import pandas as pd
                from pathlib import Path
                
                output_dir = Path(output_path)
                output_dir.mkdir(parents=True, exist_ok=True)
                
                file_path = output_dir / f"{table_name}.parquet"
                df.to_parquet(file_path, compression='snappy', index=False)
                
                results['files_created'].append(str(file_path))
                results['total_rows'] += len(df)
                
                logger.info(f"Saved {len(df):,} rows to {file_path}")
            
            results['tables_processed'] += 1
            
        except Exception as e:
            logger.error(f"Failed to extract {table_name} to Parquet: {str(e)}")
    
    # Dispose connection
    if source_engine:
        source_engine.dispose()
    
    logger.info(f"SQL to Parquet Flow completed. Created {len(results['files_created'])} files.")
    return results


@flow(
    name="Data Validation Flow",
    description="Standalone data validation flow for existing datasets",
    version="1.0.0"
)
def data_validation_flow(
    project_path: str,
    data_source: str = "staging",  # staging, production, or parquet
    table_names: Optional[List[str]] = None
) -> Dict[str, Any]:
    """
    Standalone data validation flow that can validate data from various sources.
    
    Args:
        project_path: Path to the project configuration directory
        data_source: Source to validate data from (staging, production, parquet)
        table_names: Optional list of specific tables to validate
    
    Returns:
        Dictionary with validation results
    """
    logger = get_run_logger()
    logger.info(f"Starting Data Validation Flow for project: {project_path}")
    
    # Load configuration
    config_manager = ConfigManager(project_path)
    project_config = config_manager.get_project_config()
    full_config = config_manager.get_full_config()
    
    # Create database connection if needed
    dest_engine = None
    if data_source in ["staging", "production"]:
        dest_engine = create_connection_task(full_config['dest_config'])
    
    # Get tables to process
    all_tables = config_manager.get_table_configs()
    if table_names:
        tables_to_process = [t for t in all_tables if t.table_name in table_names]
    else:
        tables_to_process = all_tables
    
    results = {
        'project_name': project_config.job_name,
        'data_source': data_source,
        'validation_results': {},
        'tables_validated': 0,
        'tables_passed': 0,
        'tables_failed': 0
    }
    
    # Validate each table
    for table_config_obj in tables_to_process:
        table_name = table_config_obj.table_name
        table_config = table_config_obj.dict()
        
        try:
            # Load data based on source
            df = _load_data_for_validation(
                data_source=data_source,
                table_config=table_config,
                dest_engine=dest_engine,
                config_manager=config_manager
            )
            
            if df is not None and not df.empty:
                # Run validation
                validation_result = validate_data_task(
                    df=df,
                    table_config=table_config,
                    project_config=full_config
                )
                
                results['validation_results'][table_name] = validation_result
                
                if validation_result.get('validation_passed', False):
                    results['tables_passed'] += 1
                else:
                    results['tables_failed'] += 1
                
                logger.info(f"Validated {table_name}: {'PASSED' if validation_result.get('validation_passed') else 'FAILED'}")
            else:
                logger.warning(f"No data found for {table_name} in {data_source}")
            
            results['tables_validated'] += 1
            
        except Exception as e:
            logger.error(f"Failed to validate {table_name}: {str(e)}")
            results['tables_failed'] += 1
    
    # Dispose connection
    if dest_engine:
        dest_engine.dispose()
    
    logger.info(f"Data Validation Flow completed. {results['tables_passed']}/{results['tables_validated']} tables passed validation.")
    return results


def _load_data_for_validation(
    data_source: str,
    table_config: Dict[str, Any],
    dest_engine: Any,
    config_manager: ConfigManager
) -> Optional[Any]:
    """Load data from specified source for validation"""
    table_name = table_config.get('table_name')
    
    if data_source == "staging":
        # Load from staging table
        stage_schema = config_manager.get_full_config().get('project_dest_stage_schema')
        query = f"SELECT * FROM {stage_schema}.{table_name}"
        return pd.read_sql(query, dest_engine)
        
    elif data_source == "production":
        # Load from production table
        prod_schema = config_manager.get_full_config().get('project_dest_prod_schema')
        query = f"SELECT * FROM {prod_schema}.{table_name}"
        return pd.read_sql(query, dest_engine)
        
    elif data_source == "parquet":
        # Load from Parquet file
        storage_config = config_manager.get_storage_config()
        parquet_path = Path(storage_config.get('intermediate_path', '')) / f"{table_name}.parquet"
        if parquet_path.exists():
            import pandas as pd
            return pd.read_parquet(parquet_path)
    
    return None


@flow(
    name="Incremental Historical Data Flow",
    description="Extract historical data incrementally from Oracle or SQL Server and load to SQL Server destination",
    version="1.0.0"
)
def incremental_historical_data_flow(
    project_path: str,
    table_names: Optional[List[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    batch_size_days: int = 30,
    max_parallel_processes: int = 1,
    skip_validation: bool = False,
    skip_cleanup: bool = False
) -> Dict[str, Any]:
    """
    Incremental historical data extraction flow that processes data in batches over a date range.
    Supports both Oracle and SQL Server as source systems and SQL Server as destination.
    Can run in parallel mode for improved performance.
    
    Args:
        project_path: Path to the project configuration directory
        table_names: Optional list of specific tables to process
        start_date: Start date for historical data extraction (YYYY-MM-DD format)
        end_date: End date for historical data extraction (YYYY-MM-DD format)
        batch_size_days: Number of days to process in each batch
        max_parallel_processes: Maximum number of parallel processes for batch processing (1 = sequential)
        skip_validation: Skip data validation step
        skip_cleanup: Skip cleanup of intermediate files
    
    Returns:
        Dictionary with processing results and metrics
    """
    logger = get_run_logger()
    logger.info(f"Starting Incremental Historical Data Flow for project: {project_path}")
    
    # Load configuration
    config_manager = ConfigManager(project_path)
    project_config = config_manager.get_project_config()
    full_config = config_manager.get_full_config()
    storage_config = config_manager.get_storage_config()
    
    # Validate source and destination database types
    source_db_type = full_config['source_config'].get('database_type', '').lower()
    dest_db_type = full_config['dest_config'].get('database_type', '').lower()
    
    if source_db_type not in ['oracle', 'mssql']:
        raise ValueError(f"Unsupported source database type: {source_db_type}. Only Oracle and SQL Server are supported.")
    
    if dest_db_type != 'mssql':
        raise ValueError(f"Unsupported destination database type: {dest_db_type}. Only SQL Server is supported.")
    
    logger.info(f"Source: {source_db_type.upper()}, Destination: {dest_db_type.upper()}")
    logger.info(f"Parallel Processing: {'Enabled' if max_parallel_processes > 1 else 'Disabled'} (Max: {max_parallel_processes})")
    
    # Set date range for processing
    if not start_date:
        start_date = "2020-01-01"  # Default start date
    if not end_date:
        end_date = pd.Timestamp.now().strftime("%Y-%m-%d")  # Default to today
    
    logger.info(f"Processing historical data from {start_date} to {end_date} in {batch_size_days}-day batches")
    
    # Create database connections
    source_engine = create_connection_task(full_config['source_config'])
    dest_engine = create_connection_task(full_config['dest_config'])
    
    # Get tables to process
    all_tables = config_manager.get_table_configs()
    if table_names:
        tables_to_process = [t for t in all_tables if t.table_name in table_names]
        logger.info(f"Processing specific tables: {table_names}")
    else:
        tables_to_process = all_tables
        logger.info(f"Processing all configured tables: {[t.table_name for t in tables_to_process]}")
    
    # Track results
    results = {
        'project_name': project_config.job_name,
        'source_database': source_db_type,
        'destination_database': dest_db_type,
        'date_range': {'start': start_date, 'end': end_date, 'batch_size_days': batch_size_days},
        'parallel_processing': {'enabled': max_parallel_processes > 1, 'max_processes': max_parallel_processes},
        'tables_processed': 0,
        'tables_succeeded': 0,
        'tables_failed': 0,
        'failed_tables': [],
        'processing_times': {},
        'validation_results': {},
        'batch_results': {},
        'total_rows_processed': 0
    }
    
    # Process each table
    for table_config_obj in tables_to_process:
        table_name = table_config_obj.table_name
        table_config = table_config_obj.dict()
        
        logger.info(f"Processing table: {table_name}")
        start_time = time.time()
        
        try:
            # Validate table configuration for incremental processing
            if not _validate_incremental_config(table_config, source_db_type):
                logger.warning(f"Table {table_name} not configured for incremental processing, skipping")
                continue
            
            # Process data in batches (with parallel processing if enabled)
            batch_results = _process_historical_batches(
                source_engine=source_engine,
                dest_engine=dest_engine,
                table_config=table_config,
                start_date=start_date,
                end_date=end_date,
                batch_size_days=batch_size_days,
                source_db_type=source_db_type,
                storage_config=storage_config,
                max_parallel_processes=max_parallel_processes,
                skip_validation=skip_validation
            )
            
            # Record batch results
            results['batch_results'][table_name] = batch_results
            
            # Record success
            processing_time = time.time() - start_time
            results['tables_succeeded'] += 1
            results['processing_times'][table_name] = round(processing_time, 2)
            results['total_rows_processed'] += batch_results.get('total_rows', 0)
            
            # Log performance metrics
            log_metrics_task(
                table_name=table_name,
                metrics={
                    'processing_time_seconds': round(processing_time, 2),
                    'rows_processed': batch_results.get('total_rows', 0),
                    'batches_processed': batch_results.get('batches_processed', 0),
                    'validation_passed': batch_results.get('validation_passed', True),
                    'parallel_processing_used': max_parallel_processes > 1
                }
            )
            
            logger.info(f"Successfully processed table {table_name} in {processing_time:.2f} seconds")
            
        except Exception as e:
            logger.error(f"Failed to process table {table_name}: {str(e)}")
            results['tables_failed'] += 1
            results['failed_tables'].append({
                'table_name': table_name,
                'error': str(e)
            })
        
        results['tables_processed'] += 1
    
    # Create summary artifact
    _create_incremental_flow_summary_artifact(results, project_config.job_name)
    
    # Dispose database connections
    if source_engine:
        source_engine.dispose()
    if dest_engine:
        dest_engine.dispose()
    
    logger.info("Incremental Historical Data Flow completed")
    return results


def _validate_incremental_config(table_config: Dict[str, Any], source_db_type: str) -> bool:
    """Validate that table configuration supports incremental processing"""
    read_config = table_config.get('read_config', {})
    
    # Check if table has datetime column for incremental processing
    dt_column = read_config.get('dt_column')
    if not dt_column:
        return False
    
    # Check if table has source table information
    if not read_config.get('source_table_name') and not read_config.get('custom_query'):
        return False
    
    return True


def _process_historical_batches(
    source_engine: Any,
    dest_engine: Any,
    table_config: Dict[str, Any],
    start_date: str,
    end_date: str,
    batch_size_days: int,
    source_db_type: str,
    storage_config: Dict[str, Any],
    max_parallel_processes: int,
    skip_validation: bool
) -> Dict[str, Any]:
    """Process historical data in batches over the specified date range with optional parallel processing"""
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    
    # Convert dates to datetime objects
    start_dt = pd.to_datetime(start_date)
    end_dt = pd.to_datetime(end_date)
    
    # Generate batch date ranges
    batch_dates = []
    current_date = start_dt
    while current_date < end_dt:
        batch_end = min(current_date + pd.Timedelta(days=batch_size_days), end_dt)
        batch_dates.append((current_date, batch_end))
        current_date = batch_end
    
    logger.info(f"Processing {len(batch_dates)} batches for table {table_name}")
    
    batch_results = {
        'batches_processed': 0,
        'batches_succeeded': 0,
        'batches_failed': 0,
        'total_rows': 0,
        'batch_details': [],
        'validation_passed': True,
        'parallel_processing_used': max_parallel_processes > 1
    }
    
    # Process batches based on parallel processing setting
    if max_parallel_processes > 1 and len(batch_dates) > 1:
        # Parallel processing
        logger.info(f"Using parallel processing with {max_parallel_processes} processes")
        batch_results = _process_batches_parallel(
            source_engine=source_engine,
            dest_engine=dest_engine,
            table_config=table_config,
            batch_dates=batch_dates,
            source_db_type=source_db_type,
            storage_config=storage_config,
            max_parallel_processes=max_parallel_processes,
            skip_validation=skip_validation
        )
    else:
        # Sequential processing
        logger.info("Using sequential processing")
        batch_results = _process_batches_sequential(
            source_engine=source_engine,
            dest_engine=dest_engine,
            table_config=table_config,
            batch_dates=batch_dates,
            source_db_type=source_db_type,
            storage_config=storage_config,
            skip_validation=skip_validation
        )
    
    return batch_results


def _process_batches_parallel(
    source_engine: Any,
    dest_engine: Any,
    table_config: Dict[str, Any],
    batch_dates: List[tuple],
    source_db_type: str,
    storage_config: Dict[str, Any],
    max_parallel_processes: int,
    skip_validation: bool
) -> Dict[str, Any]:
    """Process batches in parallel using concurrent.futures"""
    import concurrent.futures
    from concurrent.futures import ThreadPoolExecutor, as_completed
    
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    
    batch_results = {
        'batches_processed': 0,
        'batches_succeeded': 0,
        'batches_failed': 0,
        'total_rows': 0,
        'batch_details': [],
        'validation_passed': True,
        'parallel_processing_used': True
    }
    
    # Create a thread-safe list for batch details
    batch_details = []
    
    def process_single_batch(batch_info):
        """Process a single batch - this function will run in parallel"""
        batch_idx, (batch_start, batch_end) = batch_info
        
        try:
            logger.info(f"Processing batch {batch_idx + 1}/{len(batch_dates)}: {batch_start.date()} to {batch_end.date()}")
            
            # Create batch-specific table configuration
            batch_table_config = _create_batch_table_config(
                table_config, batch_start, batch_end, source_db_type
            )
            
            # Extract data for this batch
            df = extract_data_task(
                source_engine=source_engine,
                table_config=batch_table_config,
                intermediate_path=storage_config.get('intermediate_path')
            )
            
            if df is None or df.empty:
                logger.info(f"No data found for batch {batch_idx + 1}")
                return {
                    'batch_number': batch_idx + 1,
                    'start_date': batch_start.strftime('%Y-%m-%d'),
                    'end_date': batch_end.strftime('%Y-%m-%d'),
                    'rows_processed': 0,
                    'validation_passed': True,
                    'status': 'no_data'
                }
            
            # Transform data
            df_transformed = transform_data_task(
                df=df,
                table_config=batch_table_config,
                intermediate_path=storage_config.get('intermediate_path')
            )
            
            # Validate data (if enabled and not skipped)
            validation_results = {"validation_passed": True}
            if not skip_validation:
                validation_results = validate_data_task(
                    df=df_transformed,
                    table_config=batch_table_config,
                    project_config=batch_table_config
                )
            
            # Load to staging
            staging_success = load_staging_task(
                df=df_transformed,
                dest_engine=dest_engine,
                table_config=batch_table_config
            )
            
            # Promote to production (if staging was successful)
            if staging_success:
                prod_success = promote_to_prod_task(
                    table_config=batch_table_config,
                    dest_engine=dest_engine
                )
            
            logger.info(f"Successfully processed batch {batch_idx + 1}: {len(df_transformed)} rows")
            
            return {
                'batch_number': batch_idx + 1,
                'start_date': batch_start.strftime('%Y-%m-%d'),
                'end_date': batch_end.strftime('%Y-%m-%d'),
                'rows_processed': len(df_transformed),
                'validation_passed': validation_results.get('validation_passed', True),
                'status': 'success'
            }
            
        except Exception as e:
            logger.error(f"Failed to process batch {batch_idx + 1}: {str(e)}")
            return {
                'batch_number': batch_idx + 1,
                'start_date': batch_start.strftime('%Y-%m-%d'),
                'end_date': batch_end.strftime('%Y-%m-%d'),
                'rows_processed': 0,
                'validation_passed': False,
                'status': 'failed',
                'error': str(e)
            }
    
    # Process batches in parallel
    with ThreadPoolExecutor(max_workers=max_parallel_processes) as executor:
        # Submit all batch processing tasks
        future_to_batch = {
            executor.submit(process_single_batch, (idx, batch_date)): (idx, batch_date)
            for idx, batch_date in enumerate(batch_dates)
        }
        
        # Collect results as they complete
        for future in as_completed(future_to_batch):
            batch_result = future.result()
            batch_details.append(batch_result)
            
            # Update counters
            batch_results['batches_processed'] += 1
            
            if batch_result['status'] == 'success':
                batch_results['batches_succeeded'] += 1
                batch_results['total_rows'] += batch_result['rows_processed']
                if not batch_result['validation_passed']:
                    batch_results['validation_passed'] = False
            elif batch_result['status'] == 'failed':
                batch_results['batches_failed'] += 1
            # 'no_data' batches don't affect success/failure counts
    
    # Sort batch details by batch number for consistent reporting
    batch_details.sort(key=lambda x: x['batch_number'])
    batch_results['batch_details'] = batch_details
    
    logger.info(f"Parallel processing completed: {batch_results['batches_succeeded']} succeeded, {batch_results['batches_failed']} failed")
    
    return batch_results


def _process_batches_sequential(
    source_engine: Any,
    dest_engine: Any,
    table_config: Dict[str, Any],
    batch_dates: List[tuple],
    source_db_type: str,
    storage_config: Dict[str, Any],
    skip_validation: bool
) -> Dict[str, Any]:
    """Process batches sequentially (original implementation)"""
    logger = get_run_logger()
    table_name = table_config.get('table_name', 'unknown')
    
    batch_results = {
        'batches_processed': 0,
        'batches_succeeded': 0,
        'batches_failed': 0,
        'total_rows': 0,
        'batch_details': [],
        'validation_passed': True,
        'parallel_processing_used': False
    }
    
    # Process each batch sequentially
    for batch_idx, (batch_start, batch_end) in enumerate(batch_dates):
        logger.info(f"Processing batch {batch_idx + 1}/{len(batch_dates)}: {batch_start.date()} to {batch_end.date()}")
        
        try:
            # Create batch-specific table configuration
            batch_table_config = _create_batch_table_config(
                table_config, batch_start, batch_end, source_db_type
            )
            
            # Extract data for this batch
            df = extract_data_task(
                source_engine=source_engine,
                table_config=batch_table_config,
                intermediate_path=storage_config.get('intermediate_path')
            )
            
            if df is None or df.empty:
                logger.info(f"No data found for batch {batch_idx + 1}")
                batch_results['batches_processed'] += 1
                continue
            
            # Transform data
            df_transformed = transform_data_task(
                df=df,
                table_config=batch_table_config,
                intermediate_path=storage_config.get('intermediate_path')
            )
            
            # Validate data (if enabled and not skipped)
            validation_results = {"validation_passed": True}
            if not skip_validation:
                validation_results = validate_data_task(
                    df=df_transformed,
                    table_config=batch_table_config,
                    project_config=batch_table_config
                )
                if not validation_results.get('validation_passed', True):
                    batch_results['validation_passed'] = False
            
            # Load to staging
            staging_success = load_staging_task(
                df=df_transformed,
                dest_engine=dest_engine,
                table_config=batch_table_config
            )
            
            # Promote to production (if staging was successful)
            if staging_success:
                prod_success = promote_to_prod_task(
                    table_config=batch_table_config,
                    dest_engine=dest_engine
                )
            
            # Record batch success
            batch_results['batches_succeeded'] += 1
            batch_results['total_rows'] += len(df_transformed)
            
            batch_results['batch_details'].append({
                'batch_number': batch_idx + 1,
                'start_date': batch_start.strftime('%Y-%m-%d'),
                'end_date': batch_end.strftime('%Y-%m-%d'),
                'rows_processed': len(df_transformed),
                'validation_passed': validation_results.get('validation_passed', True),
                'status': 'success'
            })
            
            logger.info(f"Successfully processed batch {batch_idx + 1}: {len(df_transformed)} rows")
            
        except Exception as e:
            logger.error(f"Failed to process batch {batch_idx + 1}: {str(e)}")
            batch_results['batches_failed'] += 1
            
            batch_results['batch_details'].append({
                'batch_number': batch_idx + 1,
                'start_date': batch_start.strftime('%Y-%m-%d'),
                'end_date': batch_end.strftime('%Y-%m-%d'),
                'rows_processed': 0,
                'validation_passed': False,
                'status': 'failed',
                'error': str(e)
            })
        
        batch_results['batches_processed'] += 1
    
    return batch_results


def _create_batch_table_config(
    table_config: Dict[str, Any],
    batch_start: pd.Timestamp,
    batch_end: pd.Timestamp,
    source_db_type: str
) -> Dict[str, Any]:
    """Create a table configuration for a specific batch with date filtering"""
    batch_config = table_config.copy()
    read_config = batch_config.get('read_config', {}).copy()
    
    # Create custom query for the batch date range
    source_table = read_config.get('source_table_name')
    source_schema = read_config.get('source_schema_name', 'dbo')
    dt_column = read_config.get('dt_column')
    
    if source_db_type == 'oracle':
        # Oracle date filtering
        date_filter = f"{dt_column} >= TO_DATE('{batch_start.strftime('%Y-%m-%d')}', 'YYYY-MM-DD') AND {dt_column} < TO_DATE('{batch_end.strftime('%Y-%m-%d')}', 'YYYY-MM-DD')"
    else:
        # SQL Server date filtering
        date_filter = f"{dt_column} >= '{batch_start.strftime('%Y-%m-%d')}' AND {dt_column} < '{batch_end.strftime('%Y-%m-%d')}'"
    
    if source_table:
        custom_query = f"SELECT * FROM {source_schema}.{source_table} WHERE {date_filter}"
    else:
        # If using existing custom query, append date filter
        existing_query = read_config.get('custom_query', '')
        if existing_query:
            # Simple append - in production, you might want more sophisticated query parsing
            custom_query = f"({existing_query}) WHERE {date_filter}"
        else:
            custom_query = f"SELECT * FROM {source_schema}.{table_config.get('table_name')} WHERE {date_filter}"
    
    read_config['custom_query'] = custom_query
    batch_config['read_config'] = read_config
    
    return batch_config


def _create_flow_summary_artifact(results: Dict[str, Any], project_name: str) -> None:
    """Create a markdown summary artifact for the flow execution"""
    
    summary_md = f"""# ETL Flow Summary: {project_name}

## Processing Results
- **Tables Processed**: {results['tables_processed']}
- **Tables Succeeded**: {results['tables_succeeded']}
- **Tables Failed**: {results['tables_failed']}
- **Success Rate**: {(results['tables_succeeded'] / results['tables_processed'] * 100):.1f}%

## Processing Times
"""
    
    if results['processing_times']:
        for table, time_taken in results['processing_times'].items():
            summary_md += f"- **{table}**: {time_taken}s\\n"
    
    if results['failed_tables']:
        summary_md += "\\n## Failed Tables\\n"
        for failed in results['failed_tables']:
            summary_md += f"- **{failed['table_name']}**: {failed['error']}\\n"
    
    if results.get('validation_results'):
        summary_md += "\\n## Validation Results\\n"
        for table, validation in results['validation_results'].items():
            status = "✅ PASSED" if validation.get('validation_passed') else "❌ FAILED"
            checks = f"{validation.get('checks_passed', 0)}/{validation.get('checks_run', 0)}"
            summary_md += f"- **{table}**: {status} ({checks} checks)\\n"
    
    create_markdown_artifact(
        key=f"flow-summary-{project_name}",
        markdown=summary_md,
        description=f"ETL Flow execution summary for {project_name}"
    )


def _create_incremental_flow_summary_artifact(results: Dict[str, Any], project_name: str) -> None:
    """Create a markdown summary artifact for the incremental flow execution"""
    
    summary_md = f"""# Incremental Historical Data Flow Summary: {project_name}

## Database Configuration
- **Source Database**: {results['source_database'].upper()}
- **Destination Database**: {results['destination_database'].upper()}

## Date Range Processing
- **Start Date**: {results['date_range']['start']}
- **End Date**: {results['date_range']['end']}
- **Batch Size**: {results['date_range']['batch_size_days']} days

## Parallel Processing Configuration
- **Parallel Processing**: {'✅ ENABLED' if results['parallel_processing']['enabled'] else '❌ DISABLED'}
- **Max Parallel Processes**: {results['parallel_processing']['max_processes']}

## Processing Results
- **Tables Processed**: {results['tables_processed']}
- **Tables Succeeded**: {results['tables_succeeded']}
- **Tables Failed**: {results['tables_failed']}
- **Success Rate**: {(results['tables_succeeded'] / results['tables_processed'] * 100):.1f}%
- **Total Rows Processed**: {results['total_rows_processed']:,}

## Processing Times
"""
    
    if results['processing_times']:
        for table, time_taken in results['processing_times'].items():
            summary_md += f"- **{table}**: {time_taken}s\\n"
    
    if results['batch_results']:
        summary_md += "\\n## Batch Processing Details\\n"
        for table, batch_result in results['batch_results'].items():
            summary_md += f"### {table}\\n"
            summary_md += f"- **Batches Processed**: {batch_result['batches_processed']}\\n"
            summary_md += f"- **Batches Succeeded**: {batch_result['batches_succeeded']}\\n"
            summary_md += f"- **Batches Failed**: {batch_result['batches_failed']}\\n"
            summary_md += f"- **Total Rows**: {batch_result['total_rows']:,}\\n"
            summary_md += f"- **Validation**: {'✅ PASSED' if batch_result.get('validation_passed') else '❌ FAILED'}\\n"
            summary_md += f"- **Parallel Processing**: {'✅ USED' if batch_result.get('parallel_processing_used') else '❌ NOT USED'}\\n"
    
    if results['failed_tables']:
        summary_md += "\\n## Failed Tables\\n"
        for failed in results['failed_tables']:
            summary_md += f"- **{failed['table_name']}**: {failed['error']}\\n"
    
    create_markdown_artifact(
        key=f"incremental-flow-summary-{project_name}",
        markdown=summary_md,
        description=f"Incremental Historical Data Flow execution summary for {project_name}"
    )
