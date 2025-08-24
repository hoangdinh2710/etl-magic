#!/usr/bin/env python3
"""
Example script demonstrating the Incremental Historical Data Flow

This script shows how to:
1. Set up and run the incremental historical data flow
2. Configure different date ranges and batch sizes
3. Handle both Oracle and SQL Server sources
4. Monitor progress and handle errors
5. Customize validation and processing options

Usage:
    python incremental_historical_example.py
"""

import os
import sys
from pathlib import Path
from datetime import datetime, timedelta
from typing import Dict, Any, Optional

# Add the project root to the Python path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

from all_functions.orchestration.flows import incremental_historical_data_flow
from all_functions.orchestration.config_manager import ConfigManager


def run_incremental_historical_flow(
    project_path: str,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    batch_size_days: int = 30,
    max_parallel_processes: int = 1,
    table_names: Optional[list] = None,
    skip_validation: bool = False,
    skip_cleanup: bool = False
) -> Dict[str, Any]:
    """
    Run the incremental historical data flow with the specified parameters.
    
    Args:
        project_path: Path to the project configuration directory
        start_date: Start date for historical data extraction (YYYY-MM-DD format)
        end_date: End date for historical data extraction (YYYY-MM-DD format)
        batch_size_days: Number of days to process in each batch
        max_parallel_processes: Maximum number of parallel processes (1 = sequential)
        table_names: Optional list of specific tables to process
        skip_validation: Skip data validation step
        skip_cleanup: Skip cleanup of intermediate files
    
    Returns:
        Dictionary with processing results and metrics
    """
    
    print(f"🚀 Starting Incremental Historical Data Flow")
    print(f"📁 Project Path: {project_path}")
    print(f"📅 Date Range: {start_date or 'Default'} to {end_date or 'Current Date'}")
    print(f"📊 Batch Size: {batch_size_days} days")
    print(f"🔄 Parallel Processes: {max_parallel_processes} ({'Sequential' if max_parallel_processes == 1 else 'Parallel'})")
    print(f"📋 Tables: {table_names or 'All configured tables'}")
    print(f"✅ Validation: {'Skipped' if skip_validation else 'Enabled'}")
    print(f"🧹 Cleanup: {'Skipped' if skip_cleanup else 'Enabled'}")
    print("-" * 80)
    
    try:
        # Run the flow
        results = incremental_historical_data_flow(
            project_path=project_path,
            table_names=table_names,
            start_date=start_date,
            end_date=end_date,
            batch_size_days=batch_size_days,
            max_parallel_processes=max_parallel_processes,
            skip_validation=skip_validation,
            skip_cleanup=skip_cleanup
        )
        
        return results
        
    except Exception as e:
        print(f"❌ Flow execution failed: {str(e)}")
        raise


def print_flow_results(results: Dict[str, Any]) -> None:
    """Print a formatted summary of the flow execution results"""
    
    print("\n" + "=" * 80)
    print("📊 INCREMENTAL HISTORICAL DATA FLOW RESULTS")
    print("=" * 80)
    
    # Basic project information
    print(f"🏷️  Project: {results.get('project_name', 'Unknown')}")
    print(f"🗄️  Source Database: {results.get('source_database', 'Unknown').upper()}")
    print(f"🎯 Destination Database: {results.get('destination_database', 'Unknown').upper()}")
    
    # Date range information
    date_range = results.get('date_range', {})
    print(f"📅 Date Range: {date_range.get('start', 'Unknown')} to {date_range.get('end', 'Unknown')}")
    print(f"📊 Batch Size: {date_range.get('batch_size_days', 'Unknown')} days")
    
    # Processing results
    print(f"\n📈 PROCESSING SUMMARY:")
    print(f"   Tables Processed: {results.get('tables_processed', 0)}")
    print(f"   Tables Succeeded: {results.get('tables_succeeded', 0)}")
    print(f"   Tables Failed: {results.get('tables_failed', 0)}")
    
    if results.get('tables_processed', 0) > 0:
        success_rate = (results.get('tables_succeeded', 0) / results.get('tables_processed', 1)) * 100
        print(f"   Success Rate: {success_rate:.1f}%")
    
    print(f"   Total Rows Processed: {results.get('total_rows_processed', 0):,}")
    
    # Processing times
    if results.get('processing_times'):
        print(f"\n⏱️  PROCESSING TIMES:")
        for table, time_taken in results.get('processing_times', {}).items():
            print(f"   {table}: {time_taken}s")
    
    # Batch processing details
    if results.get('batch_results'):
        print(f"\n🔄 BATCH PROCESSING DETAILS:")
        for table, batch_result in results.get('batch_results', {}).items():
            print(f"   📋 {table}:")
            print(f"      Batches: {batch_result.get('batches_processed', 0)}")
            print(f"      Succeeded: {batch_result.get('batches_succeeded', 0)}")
            print(f"      Failed: {batch_result.get('batches_failed', 0)}")
            print(f"      Rows: {batch_result.get('total_rows', 0):,}")
            print(f"      Validation: {'✅ PASSED' if batch_result.get('validation_passed') else '❌ FAILED'}")
    
    # Failed tables
    if results.get('failed_tables'):
        print(f"\n❌ FAILED TABLES:")
        for failed in results.get('failed_tables', []):
            print(f"   {failed.get('table_name', 'Unknown')}: {failed.get('error', 'Unknown error')}")
    
    print("\n" + "=" * 80)


def create_sample_project_config() -> str:
    """Create a sample project configuration for demonstration purposes"""
    
    # Create the project directory
    project_dir = Path("projects/incremental_historical_demo")
    project_dir.mkdir(parents=True, exist_ok=True)
    
    # Copy the template configuration
    template_config = Path("project_templates/incremental_historical/config.yaml")
    if template_config.exists():
        import shutil
        shutil.copy2(template_config, project_dir / "config.yaml")
        print(f"✅ Created sample project configuration at: {project_dir}")
        return str(project_dir)
    else:
        print("⚠️  Template configuration not found. Please ensure the incremental_historical template exists.")
        return None


def main():
    """Main function demonstrating different usage scenarios"""
    
    print("🔧 INCREMENTAL HISTORICAL DATA FLOW DEMONSTRATION")
    print("=" * 80)
    
    # Check if we have a project configuration
    project_path = "projects/incremental_historical_demo"
    
    if not Path(project_path).exists():
        print("📁 Creating sample project configuration...")
        project_path = create_sample_project_config()
        if not project_path:
            print("❌ Failed to create sample project. Exiting.")
            return
    
    # Example 1: Basic historical data extraction
    print("\n" + "=" * 80)
    print("📚 EXAMPLE 1: Basic Historical Data Extraction")
    print("=" * 80)
    
    try:
        results = run_incremental_historical_flow(
            project_path=project_path,
            start_date="2023-01-01",
            end_date="2023-12-31",
            batch_size_days=30,
            skip_validation=False,
            skip_cleanup=False
        )
        
        print_flow_results(results)
        
    except Exception as e:
        print(f"❌ Example 1 failed: {str(e)}")
    
    # Example 2: Large historical range with smaller batches
    print("\n" + "=" * 80)
    print("📚 EXAMPLE 2: Large Historical Range with Smaller Batches")
    print("=" * 80)
    
    try:
        results = run_incremental_historical_flow(
            project_path=project_path,
            start_date="2020-01-01",
            end_date="2023-12-31",
            batch_size_days=7,  # Weekly batches for large date range
            table_names=["sales_transactions"],  # Process only specific table
            skip_validation=True,  # Skip validation for faster processing
            skip_cleanup=False
        )
        
        print_flow_results(results)
        
    except Exception as e:
        print(f"❌ Example 2 failed: {str(e)}")
    
    # Example 3: Recent data with daily batches
    print("\n" + "=" * 80)
    print("📚 EXAMPLE 3: Recent Data with Daily Batches")
    print("=" * 80)
    
    try:
        # Calculate dates relative to today
        end_date = datetime.now().strftime("%Y-%m-%d")
        start_date = (datetime.now() - timedelta(days=90)).strftime("%Y-%m-%d")
        
        results = run_incremental_historical_flow(
            project_path=project_path,
            start_date=start_date,
            end_date=end_date,
            batch_size_days=1,  # Daily batches for recent data
            max_parallel_processes=1,  # Sequential processing for daily batches
            table_names=["customer_orders", "product_inventory"],
            skip_validation=False,
            skip_cleanup=True  # Keep intermediate files for debugging
        )
        
        print_flow_results(results)
        
    except Exception as e:
        print(f"❌ Example 3 failed: {str(e)}")
    
    # Example 4: Parallel processing for large historical range
    print("\n" + "=" * 80)
    print("📚 EXAMPLE 4: Parallel Processing for Large Historical Range")
    print("=" * 80)
    
    try:
        results = run_incremental_historical_flow(
            project_path=project_path,
            start_date="2020-01-01",
            end_date="2023-12-31",
            batch_size_days=7,  # Weekly batches for large date range
            max_parallel_processes=4,  # Use 4 parallel processes
            table_names=["sales_transactions"],  # Process only specific table
            skip_validation=True,  # Skip validation for faster processing
            skip_cleanup=False
        )
        
        print_flow_results(results)
        
    except Exception as e:
        print(f"❌ Example 4 failed: {str(e)}")
    
    # Example 5: High-performance parallel processing
    print("\n" + "=" * 80)
    print("📚 EXAMPLE 5: High-Performance Parallel Processing")
    print("=" * 80)
    
    try:
        results = run_incremental_historical_flow(
            project_path=project_path,
            start_date="2015-01-01",
            end_date="2023-12-31",
            batch_size_days=30,  # Monthly batches for very large date range
            max_parallel_processes=8,  # Use 8 parallel processes for maximum performance
            table_names=["sales_transactions", "customer_orders"],
            skip_validation=True,  # Skip validation for maximum speed
            skip_cleanup=True  # Keep intermediate files for analysis
        )
        
        print_flow_results(results)
        
    except Exception as e:
        print(f"❌ Example 5 failed: {str(e)}")
    
    print("\n" + "=" * 80)
    print("🎉 DEMONSTRATION COMPLETED")
    print("=" * 80)
    print("\n💡 Tips for Production Use:")
    print("   • Set test_mode to false in production")
    print("   • Adjust batch_size_days based on your data volume and system performance")
    print("   • Use parallel processing (max_parallel_processes > 1) for large historical datasets")
    print("   • Start with 2-4 parallel processes and increase based on system resources")
    print("   • Monitor batch processing times and adjust accordingly")
    print("   • Use appropriate validation rules for your data quality requirements")
    print("   • Consider using connection pooling for high-volume historical data")
    print("   • Implement proper error handling and alerting for production environments")
    print("   • Parallel processing works best with 4+ batches and sufficient system resources")


if __name__ == "__main__":
    main()
