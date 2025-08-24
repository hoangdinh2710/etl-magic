#!/usr/bin/env python3
"""
ETL Orchestration Runner

This script serves as the main entry point for running ETL orchestration flows.
It provides a command-line interface for executing different types of flows
and managing the orchestration lifecycle.
"""

import argparse
import sys
import os
from pathlib import Path
from typing import List, Optional

# Add the all_functions package to the path
sys.path.insert(0, str(Path(__file__).parent / "all_functions"))

from all_functions.orchestration.flow_factory import (
    FlowFactory, 
    create_project_etl_flow,
    create_batch_processing_flow,
    create_data_pipeline_flow
)
from all_functions.orchestration.config_manager import ConfigManager


def main():
    """Main entry point for the orchestration runner"""
    parser = create_argument_parser()
    args = parser.parse_args()
    
    try:
        if args.command == "run":
            run_single_project(args)
        elif args.command == "batch":
            run_batch_projects(args)
        elif args.command == "validate":
            validate_project_config(args)
        elif args.command == "list":
            list_available_projects(args)
        elif args.command == "deploy":
            deploy_flows(args)
        else:
            parser.print_help()
            
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)


def create_argument_parser():
    """Create command line argument parser"""
    parser = argparse.ArgumentParser(
        description="ETL Orchestration Runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  # Run a single project with standard ETL flow
  python orchestration_runner.py run --project projects/project_a --flow standard_etl
  
  # Run specific tables from a project
  python orchestration_runner.py run --project projects/project_a --tables table1,table2
  
  # Run SQL to Parquet export
  python orchestration_runner.py run --project projects/export_job --flow sql_to_parquet
  
  # Run validation only
  python orchestration_runner.py run --project projects/project_a --flow data_validation
  
  # Batch process multiple projects
  python orchestration_runner.py batch --projects projects/project_a,projects/project_b
  
  # Validate project configuration
  python orchestration_runner.py validate --project projects/project_a
  
  # List all available projects
  python orchestration_runner.py list
  
  # Deploy flows to Prefect server
  python orchestration_runner.py deploy --project projects/project_a
        """
    )
    
    subparsers = parser.add_subparsers(dest="command", help="Available commands")
    
    # Run command
    run_parser = subparsers.add_parser("run", help="Run a single project flow")
    run_parser.add_argument("--project", "-p", required=True, help="Path to project directory")
    run_parser.add_argument("--flow", "-f", default="standard_etl", 
                           choices=["standard_etl", "sql_to_parquet", "data_validation"],
                           help="Type of flow to run")
    run_parser.add_argument("--tables", "-t", help="Comma-separated list of specific tables to process")
    run_parser.add_argument("--skip-validation", action="store_true", help="Skip data validation")
    run_parser.add_argument("--skip-cleanup", action="store_true", help="Skip cleanup of intermediate files")
    run_parser.add_argument("--test-mode", action="store_true", help="Run in test mode")
    
    # Batch command
    batch_parser = subparsers.add_parser("batch", help="Run multiple projects in batch")
    batch_parser.add_argument("--projects", "-p", required=True, 
                             help="Comma-separated list of project directories")
    batch_parser.add_argument("--flow", "-f", default="standard_etl",
                             choices=["standard_etl", "sql_to_parquet", "data_validation"],
                             help="Type of flow to run for all projects")
    batch_parser.add_argument("--parallel", action="store_true", help="Run projects in parallel")
    
    # Validate command
    validate_parser = subparsers.add_parser("validate", help="Validate project configuration")
    validate_parser.add_argument("--project", "-p", required=True, help="Path to project directory")
    
    # List command
    list_parser = subparsers.add_parser("list", help="List all available projects")
    list_parser.add_argument("--base-path", default="projects", help="Base path to search for projects")
    
    # Deploy command
    deploy_parser = subparsers.add_parser("deploy", help="Deploy flows to Prefect server")
    deploy_parser.add_argument("--project", "-p", help="Path to project directory (optional, deploys all if not specified)")
    deploy_parser.add_argument("--work-pool", default="local-pool", help="Prefect work pool name")
    
    return parser


def run_single_project(args):
    """Run a single project flow"""
    print(f"🚀 Starting ETL orchestration for project: {args.project}")
    print(f"📋 Flow type: {args.flow}")
    
    # Validate project path
    project_path = Path(args.project)
    if not project_path.exists():
        raise ValueError(f"Project directory not found: {args.project}")
    
    config_file = project_path / "config.yaml"
    if not config_file.exists():
        raise ValueError(f"Project configuration not found: {config_file}")
    
    # Parse table list if provided
    table_names = None
    if args.tables:
        table_names = [t.strip() for t in args.tables.split(",")]
        print(f"📊 Processing specific tables: {table_names}")
    
    # Create and run the flow
    factory = FlowFactory()
    
    if args.flow == "standard_etl":
        flow = factory.create_project_flow(str(project_path), "standard_etl")
        result = flow(
            table_names=table_names,
            skip_validation=args.skip_validation,
            skip_cleanup=args.skip_cleanup
        )
    elif args.flow == "sql_to_parquet":
        flow = factory.create_project_flow(str(project_path), "sql_to_parquet")
        result = flow(table_names=table_names)
    elif args.flow == "data_validation":
        flow = factory.create_project_flow(str(project_path), "data_validation")
        result = flow(table_names=table_names)
    
    # Print summary
    print("\\n" + "="*50)
    print("🎯 EXECUTION SUMMARY")
    print("="*50)
    
    if isinstance(result, dict):
        if 'tables_processed' in result:
            print(f"📊 Tables processed: {result['tables_processed']}")
            print(f"✅ Successful: {result.get('tables_succeeded', 0)}")
            print(f"❌ Failed: {result.get('tables_failed', 0)}")
            
            if result.get('failed_tables'):
                print("\\n⚠️  Failed tables:")
                for failed in result['failed_tables']:
                    print(f"  - {failed['table_name']}: {failed['error']}")
        
        if 'files_created' in result:
            print(f"📁 Files created: {len(result['files_created'])}")
            print(f"📈 Total rows exported: {result.get('total_rows', 0):,}")
    
    print("\\n✨ Orchestration completed!")


def run_batch_projects(args):
    """Run multiple projects in batch"""
    project_paths = [p.strip() for p in args.projects.split(",")]
    
    print(f"🚀 Starting batch ETL orchestration for {len(project_paths)} projects")
    print(f"📋 Flow type: {args.flow}")
    print(f"📂 Projects: {project_paths}")
    
    # Validate all project paths
    for project_path in project_paths:
        if not Path(project_path).exists():
            raise ValueError(f"Project directory not found: {project_path}")
    
    # Create and run the batch flow
    factory = FlowFactory()
    batch_flow = factory.create_multi_project_flow(
        project_paths, 
        flow_pattern=args.flow,
        parallel_execution=args.parallel
    )
    
    results = batch_flow()
    
    # Print summary
    print("\\n" + "="*50)
    print("🎯 BATCH EXECUTION SUMMARY")
    print("="*50)
    
    successful_projects = 0
    failed_projects = 0
    
    for project_name, result in results.items():
        if isinstance(result, dict) and 'error' not in result:
            successful_projects += 1
            tables_processed = result.get('tables_processed', 0)
            tables_succeeded = result.get('tables_succeeded', 0)
            print(f"✅ {project_name}: {tables_succeeded}/{tables_processed} tables succeeded")
        else:
            failed_projects += 1
            error = result.get('error', 'Unknown error') if isinstance(result, dict) else str(result)
            print(f"❌ {project_name}: {error}")
    
    print(f"\\n📊 Projects: {successful_projects + failed_projects} total, {successful_projects} succeeded, {failed_projects} failed")
    print("\\n✨ Batch orchestration completed!")


def validate_project_config(args):
    """Validate project configuration"""
    print(f"🔍 Validating project configuration: {args.project}")
    
    project_path = Path(args.project)
    if not project_path.exists():
        raise ValueError(f"Project directory not found: {args.project}")
    
    try:
        config_manager = ConfigManager(str(project_path))
        project_config = config_manager.get_project_config()
        table_configs = config_manager.get_table_configs()
        
        print("✅ Configuration validation successful!")
        print(f"📋 Project: {project_config.job_name}")
        print(f"📊 Tables configured: {len(table_configs)}")
        print(f"🔄 Flow: {project_config.flow_name}")
        print(f"🧪 Test mode: {project_config.test_mode}")
        print(f"✨ Data validation: {project_config.enable_data_validation}")
        
        # Validate database connections
        try:
            source_config = config_manager.get_database_config('source')
            dest_config = config_manager.get_database_config('dest')
            print("✅ Database configurations valid")
        except Exception as e:
            print(f"⚠️  Database configuration warning: {e}")
        
        print("\\n📋 Configured Tables:")
        for table_config in table_configs:
            print(f"  - {table_config.table_name}")
        
    except Exception as e:
        print(f"❌ Configuration validation failed: {e}")
        sys.exit(1)


def list_available_projects(args):
    """List all available projects"""
    print(f"🔍 Searching for projects in: {args.base_path}")
    
    base_path = Path(args.base_path)
    if not base_path.exists():
        print(f"❌ Base path not found: {args.base_path}")
        return
    
    projects = []
    for item in base_path.iterdir():
        if item.is_dir():
            config_file = item / "config.yaml"
            if config_file.exists():
                try:
                    config_manager = ConfigManager(str(item))
                    project_config = config_manager.get_project_config()
                    projects.append({
                        'path': str(item),
                        'name': project_config.job_name,
                        'description': project_config.job_description,
                        'tables': len(config_manager.get_table_configs())
                    })
                except Exception as e:
                    projects.append({
                        'path': str(item),
                        'name': item.name,
                        'description': f"Configuration error: {e}",
                        'tables': 0
                    })
    
    if not projects:
        print("❌ No projects found")
        return
    
    print(f"\\n📋 Found {len(projects)} projects:")
    print("="*80)
    
    for project in projects:
        print(f"📂 {project['path']}")
        print(f"   Name: {project['name']}")
        print(f"   Description: {project['description']}")
        print(f"   Tables: {project['tables']}")
        print()


def deploy_flows(args):
    """Deploy flows to Prefect server"""
    print("🚀 Deploying flows to Prefect server...")
    print("⚠️  Note: Deployment functionality requires Prefect CLI and server setup")
    print("🔧 This is a placeholder for future deployment automation")
    
    # This would be implemented with Prefect deployment APIs
    # For now, provide instructions for manual deployment
    
    if args.project:
        print(f"\\n📋 To deploy project {args.project} manually:")
        print(f"   1. Navigate to project directory: cd {args.project}")
        print(f"   2. Create deployment: prefect deployment build orchestration_runner.py:run_flow")
        print(f"   3. Apply deployment: prefect deployment apply run_flow-deployment.yaml")
    else:
        print("\\n📋 To deploy all projects:")
        print("   1. Run this command for each project individually")
        print("   2. Or use Prefect's bulk deployment features")


if __name__ == "__main__":
    main()
