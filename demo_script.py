#!/usr/bin/env python3
"""
ETL Magic Demo Script

This script demonstrates the key capabilities of the ETL Magic orchestration framework.
It shows how to use the framework both programmatically and via CLI.
"""

import sys
import os
from pathlib import Path

# Add the all_functions package to the path
sys.path.insert(0, str(Path(__file__).parent / "all_functions"))

def main():
    print("🎭 ETL Magic Orchestration Framework Demo")
    print("=" * 50)
    
    demo_config_validation()
    demo_framework_components()
    demo_cli_usage()
    
    print("\n🎉 Demo completed! Check README.md and GETTING_STARTED.md for detailed usage.")

def demo_config_validation():
    """Demonstrate configuration validation"""
    print("\n📋 1. Configuration Management Demo")
    print("-" * 30)
    
    try:
        from all_functions.orchestration.config_manager import ConfigManager
        
        # Try to load project_a configuration
        project_path = "projects/project_a"
        if Path(project_path).exists():
            print(f"✅ Loading configuration from: {project_path}")
            
            config_manager = ConfigManager(project_path)
            project_config = config_manager.get_project_config()
            
            print(f"   📊 Project: {project_config.job_name}")
            print(f"   🔄 Flow: {project_config.flow_name}")
            print(f"   🧪 Test mode: {project_config.test_mode}")
            print(f"   ✨ Data validation: {project_config.enable_data_validation}")
            
            table_configs = config_manager.get_table_configs()
            print(f"   📋 Tables configured: {len(table_configs)}")
            for table in table_configs:
                print(f"      - {table.table_name}")
        else:
            print(f"⚠️  Project directory not found: {project_path}")
            
    except Exception as e:
        print(f"❌ Configuration demo failed: {e}")
        print("   💡 This is expected if dependencies aren't installed yet")

def demo_framework_components():
    """Demonstrate framework components"""
    print("\n🏗️  2. Framework Components Demo")
    print("-" * 30)
    
    try:
        from all_functions.orchestration.flow_factory import FlowFactory
        
        print("✅ FlowFactory imported successfully")
        
        factory = FlowFactory()
        patterns = factory.list_flow_patterns()
        
        print(f"   📋 Available flow patterns: {patterns}")
        
        # Show that we can create flows (without running them)
        print("   🔧 Flow creation capabilities:")
        print("      - Standard ETL flows")
        print("      - SQL to Parquet export flows") 
        print("      - Data validation flows")
        print("      - Multi-project batch flows")
        print("      - Custom flow composition")
        
    except Exception as e:
        print(f"❌ Component demo failed: {e}")
        print("   💡 Install dependencies: cd all_functions && pip install -e .")

def demo_cli_usage():
    """Demonstrate CLI usage examples"""
    print("\n🖥️  3. CLI Usage Examples")
    print("-" * 30)
    
    print("📋 Common CLI commands:")
    print()
    
    examples = [
        ("List all projects", "python orchestration_runner.py list"),
        ("Validate project config", "python orchestration_runner.py validate --project projects/project_a"),
        ("Run standard ETL", "python orchestration_runner.py run --project projects/project_a"),
        ("Run specific tables", "python orchestration_runner.py run --project projects/project_a --tables customers,orders"),
        ("Export to Parquet", "python orchestration_runner.py run --project projects/project_a --flow sql_to_parquet"),
        ("Batch processing", "python orchestration_runner.py batch --projects projects/project_a,projects/sales_reporting"),
        ("Validation only", "python orchestration_runner.py run --project projects/project_a --flow data_validation")
    ]
    
    for description, command in examples:
        print(f"   {description}:")
        print(f"      {command}")
        print()

def demo_project_structure():
    """Show the project structure"""
    print("\n📁 4. Project Structure Overview")
    print("-" * 30)
    
    structure = {
        "all_functions/": "Core ETL package with orchestration components",
        "projects/": "Individual ETL project configurations",
        "project_templates/": "Templates for creating new projects",
        "global_config.yaml": "System-wide configuration settings",
        "orchestration_runner.py": "Main CLI for running orchestration",
        "README.md": "Complete documentation",
        "GETTING_STARTED.md": "Step-by-step setup guide"
    }
    
    for path, description in structure.items():
        exists = "✅" if Path(path).exists() else "❌"
        print(f"   {exists} {path:<25} - {description}")

if __name__ == "__main__":
    main()
