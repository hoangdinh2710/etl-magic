#!/usr/bin/env python3
"""
Simple test to verify the project structure without importing dependencies
"""

from pathlib import Path
import yaml

def test_project_structure():
    """Test that the project structure is correct"""
    print("🧪 Testing ETL Magic Project Structure")
    print("=" * 40)
    
    # Check key directories and files
    checks = [
        ("all_functions/pyproject.toml", "ETL package configuration"),
        ("global_config.yaml", "Global configuration"),
        ("projects/project_a/config.yaml", "Project A configuration"),
        ("projects/sales_reporting/config.yaml", "Sales reporting project"),
        ("project_templates/standard_etl/config.yaml", "Standard ETL template"),
        ("project_templates/sql_to_parquet/config.yaml", "SQL to Parquet template"),
        ("orchestration_runner.py", "Main CLI script"),
        ("README.md", "Documentation"),
        ("GETTING_STARTED.md", "Getting started guide")
    ]
    
    for file_path, description in checks:
        path = Path(file_path)
        status = "✅" if path.exists() else "❌"
        print(f"{status} {file_path:<40} - {description}")
    
    print()
    
    # Test configuration loading
    test_config_files()
    
    # Show project summary
    show_project_summary()

def test_config_files():
    """Test that configuration files are valid YAML"""
    print("🔍 Testing Configuration Files")
    print("-" * 30)
    
    config_files = [
        "global_config.yaml",
        "projects/project_a/config.yaml", 
        "projects/sales_reporting/config.yaml",
        "project_templates/standard_etl/config.yaml",
        "project_templates/sql_to_parquet/config.yaml"
    ]
    
    for config_file in config_files:
        path = Path(config_file)
        if path.exists():
            try:
                with open(path, 'r') as f:
                    config = yaml.safe_load(f)
                print(f"✅ {config_file} - Valid YAML")
                
                # Show basic project info if available
                if 'project_settings' in config:
                    job_name = config['project_settings'].get('job_name', 'Unknown')
                    table_count = len(config['project_settings'].get('tables_to_process', []))
                    print(f"   📋 Job: {job_name}, Tables: {table_count}")
                    
            except Exception as e:
                print(f"❌ {config_file} - Invalid YAML: {e}")
        else:
            print(f"⚠️  {config_file} - File not found")
    
    print()

def show_project_summary():
    """Show summary of available projects"""
    print("📊 Available Projects Summary")
    print("-" * 30)
    
    projects_dir = Path("projects")
    if not projects_dir.exists():
        print("❌ Projects directory not found")
        return
    
    project_count = 0
    for item in projects_dir.iterdir():
        if item.is_dir():
            config_file = item / "config.yaml"
            if config_file.exists():
                try:
                    with open(config_file, 'r') as f:
                        config = yaml.safe_load(f)
                    
                    project_settings = config.get('project_settings', {})
                    job_name = project_settings.get('job_name', item.name)
                    description = project_settings.get('job_description', 'No description')
                    table_count = len(project_settings.get('tables_to_process', []))
                    test_mode = project_settings.get('test_mode', True)
                    
                    print(f"📂 {item.name}")
                    print(f"   Name: {job_name}")
                    print(f"   Description: {description}")
                    print(f"   Tables: {table_count}")
                    print(f"   Test Mode: {test_mode}")
                    print()
                    
                    project_count += 1
                    
                except Exception as e:
                    print(f"❌ {item.name} - Configuration error: {e}")
    
    print(f"📈 Total projects found: {project_count}")
    
    # Show templates
    print("\n📋 Available Templates")
    print("-" * 20)
    
    templates_dir = Path("project_templates")
    if templates_dir.exists():
        for template in templates_dir.iterdir():
            if template.is_dir():
                print(f"🎨 {template.name}")

if __name__ == "__main__":
    test_project_structure()
