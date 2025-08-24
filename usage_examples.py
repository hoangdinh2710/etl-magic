#!/usr/bin/env python3
"""
ETL Orchestration Usage Examples

This script shows different ways to use the new orchestration system
with your existing ETL projects.
"""

import sys
from pathlib import Path

# Add the package to path
sys.path.insert(0, str(Path(__file__).parent / "all_functions"))

def example_1_basic_flow():
    """Example 1: Run a standard ETL flow programmatically"""
    print("🔄 Example 1: Standard ETL Flow")
    print("-" * 30)
    
    try:
        from all_functions.orchestration import standard_etl_flow
        
        # Run the flow for project_a
        result = standard_etl_flow(
            project_path="projects/project_a",
            table_names=None,  # Process all tables
            skip_validation=False,
            skip_cleanup=False
        )
        
        print(f"✅ Flow completed. Tables processed: {result.get('tables_processed', 0)}")
        return result
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

def example_2_sql_to_parquet():
    """Example 2: Export specific tables to Parquet"""
    print("\n📁 Example 2: SQL to Parquet Export")
    print("-" * 30)
    
    try:
        from all_functions.orchestration import sql_to_parquet_flow
        
        # Export only customer data
        result = sql_to_parquet_flow(
            project_path="projects/project_a",
            table_names=["customers"],  # Only customers table
            output_path="data/exports/customers"
        )
        
        print(f"✅ Export completed. Files created: {len(result.get('files_created', []))}")
        for file_path in result.get('files_created', []):
            print(f"   📄 {file_path}")
            
        return result
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

def example_3_config_manager():
    """Example 3: Using ConfigManager directly"""
    print("\n⚙️  Example 3: Configuration Management")
    print("-" * 30)
    
    try:
        from all_functions.orchestration import ConfigManager
        
        # Load project configuration
        config_manager = ConfigManager("projects/project_a")
        
        # Get project details
        project_config = config_manager.get_project_config()
        print(f"📋 Project: {project_config.job_name}")
        print(f"🔄 Flow: {project_config.flow_name}")
        print(f"🧪 Test mode: {project_config.test_mode}")
        print(f"✨ Validation enabled: {project_config.enable_data_validation}")
        
        # Get table configurations
        table_configs = config_manager.get_table_configs()
        print(f"📊 Tables configured: {len(table_configs)}")
        for table in table_configs:
            print(f"   - {table.table_name}")
            
        # Get database configs
        source_config = config_manager.get_database_config('source')
        print(f"🔌 Source DB: {source_config.database_type}")
        
        return config_manager
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

def example_4_flow_factory():
    """Example 4: Creating custom flows with FlowFactory"""
    print("\n🏭 Example 4: Flow Factory")
    print("-" * 30)
    
    try:
        from all_functions.orchestration import FlowFactory
        
        factory = FlowFactory()
        
        # List available patterns
        patterns = factory.list_flow_patterns()
        print(f"📋 Available patterns: {patterns}")
        
        # Create a project-specific flow
        project_flow = factory.create_project_flow(
            project_path="projects/project_a",
            flow_pattern="standard_etl"
        )
        
        print(f"✅ Created project flow: {project_flow}")
        print("   💡 You can now run this flow with custom parameters")
        
        # Create a multi-project batch flow
        batch_flow = factory.create_multi_project_flow(
            project_paths=["projects/project_a", "projects/sales_reporting"],
            flow_pattern="standard_etl",
            parallel_execution=False
        )
        
        print(f"✅ Created batch flow for multiple projects")
        
        return factory
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

def example_5_validation_only():
    """Example 5: Data validation without processing"""
    print("\n✅ Example 5: Data Validation Only")
    print("-" * 30)
    
    try:
        from all_functions.orchestration import data_validation_flow
        
        # Validate data in staging tables
        result = data_validation_flow(
            project_path="projects/project_a",
            data_source="staging",  # staging, production, or parquet
            table_names=None  # All tables
        )
        
        validation_results = result.get('validation_results', {})
        print(f"📊 Tables validated: {result.get('tables_validated', 0)}")
        print(f"✅ Passed: {result.get('tables_passed', 0)}")
        print(f"❌ Failed: {result.get('tables_failed', 0)}")
        
        for table_name, validation in validation_results.items():
            status = "✅ PASSED" if validation.get('validation_passed') else "❌ FAILED"
            checks = f"{validation.get('checks_passed', 0)}/{validation.get('checks_run', 0)}"
            print(f"   {table_name}: {status} ({checks} checks)")
            
        return result
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return None

def example_6_using_existing_functions():
    """Example 6: How orchestration uses your existing functions"""
    print("\n🔧 Example 6: Integration with Existing Functions")
    print("-" * 30)
    
    print("The orchestration system uses your existing functions:")
    print("✅ config_loader.py → Enhanced by ConfigManager")
    print("✅ data_processor.py → extract_and_load() wrapped in flows")
    print("✅ data_reader.py → process_and_extract_data() as extract_data_task")
    print("✅ data_writter.py → write_dataframe_to_stage_layer() as load_staging_task")
    print("✅ database_connector.py → create_database_engine() as create_connection_task")
    
    print("\n🆕 New capabilities added:")
    print("✅ Prefect orchestration with retry logic")
    print("✅ Great Expectations data validation")
    print("✅ Rich monitoring and logging")
    print("✅ Parquet export capabilities")
    print("✅ Multi-project batch processing")
    print("✅ Configuration validation")

def main():
    """Run all examples"""
    print("🎭 ETL Orchestration Usage Examples")
    print("=" * 50)
    print("These examples show how to use the new orchestration system")
    print("with your existing ETL projects and configurations.")
    print()
    
    # Show integration with existing functions
    example_6_using_existing_functions()
    
    # Configuration management
    config_manager = example_3_config_manager()
    
    # Flow factory
    factory = example_4_flow_factory()
    
    print("\n💡 To run the actual flows:")
    print("   1. Install dependencies: cd all_functions && pip install -e .")
    print("   2. Set up .env.global with your database connections")
    print("   3. Configure projects/project_a/.env with source database")
    print("   4. Run: python orchestration_runner.py run --project projects/project_a")
    
    print("\n📚 Documentation:")
    print("   - README.md: Complete framework documentation")
    print("   - GETTING_STARTED.md: Step-by-step setup guide")
    print("   - FRAMEWORK_SUMMARY.md: Implementation summary")

if __name__ == "__main__":
    main()

