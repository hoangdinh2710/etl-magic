# Migration Guide: From Legacy ETL to Orchestration Framework

This guide explains the changes made to your existing ETL functions and how to migrate to the new orchestration system.

## 🔍 **Analysis of Your Existing ETL Functions**

### ✅ **What Works Well (No Changes Needed)**
- **Database Connectors**: Your `database_connector.py` is excellent - supports both Oracle and SQL Server with fallback mechanisms
- **Data Reading Logic**: `data_reader.py` handles complex query generation well
- **Data Writing Functions**: `data_writter.py` supports multiple write patterns (replace, append, upsert)
- **Configuration Loading**: `config_loader.py` has robust YAML and environment handling

### 🔧 **Critical Fixes Applied**

#### **1. Bug Fixes in `data_processor.py`**
```python
# FIXED: Was checking source_engine instead of dest_engine
if not dest_engine:  # Fixed from: if not source_engine:
    print("CRITICAL: Could not create database engine for destination. Exiting.")
```

#### **2. Bug Fixes in `main.py`**
```python
# FIXED: Invalid dictionary assignment
configs['test_mode'] = test_mode  # Fixed from: configs[configs] = test_mode

# FIXED: Function call timing issue
job_fn=lambda: extract_and_load(configs)  # Fixed from: extract_and_load(configs)
```

#### **3. Logic Improvements in `data_writter.py`**
```python
# IMPROVED: Fixed cascading if-else logic using elif
if test_mode:
    query = generate_trunc_n_load_query(...)
elif custom_query:
    query = custom_query
elif write_type == "trunc_n_load":
    query = generate_trunc_n_load_query(...)
# ... etc
```

## 🏗️ **New Orchestration Enhancements**

### **1. Legacy Compatibility Adapter** (`legacy_adapter.py`)
Ensures your existing configurations work with the new system:

```python
from all_functions.orchestration import LegacyConfigAdapter

# Automatically adapt legacy configurations
adapted_config = LegacyConfigAdapter.adapt_project_config(your_config)

# Create table configs in the correct format
table_config = create_legacy_table_config(
    table_name="customers",
    source_table_name="customers", 
    source_schema_name="dbo",
    write_mode="upsert",
    upsert_keys=["customer_id"]
)
```

### **2. Enhanced Error Handling** (`error_handler.py`)
Provides robust error handling with retry logic:

```python
from all_functions.orchestration import with_retries, error_context

# Add retry logic to any function
@with_retries(max_retries=3, delay_seconds=60)
def my_etl_function():
    # Your existing ETL code
    pass

# Use error context for better error tracking
with error_context("data extraction", "customers"):
    df = process_and_extract_data(engine, table_config)
```

### **3. Configuration Validation**
Ensures configurations are valid before execution:

```python
from all_functions.orchestration import ensure_legacy_compatibility

# Validate and adapt configuration
validated_config = ensure_legacy_compatibility(your_config)
```

## 🔄 **Migration Strategies**

### **Strategy 1: Gradual Migration (Recommended)**

**Phase 1: Use Enhanced Legacy Functions**
```python
# Your existing code with fixes
from all_functions.main import run_all

# This now works with the bug fixes
run_all("projects/project_a", test_mode=True)
```

**Phase 2: Add Orchestration Layer**
```python
# Use orchestration with your existing config
from all_functions.orchestration import standard_etl_flow

result = standard_etl_flow(project_path="projects/project_a")
```

**Phase 3: Use Advanced Features**
```python
# Use CLI for full orchestration
python orchestration_runner.py run --project projects/project_a
```

### **Strategy 2: Direct Migration**

Move directly to the new orchestration system:

```python
# Old way
from all_functions.config_loader import load_all_configs
from all_functions.data_processor import extract_and_load

configs = load_all_configs("config.yaml", ".env")
extract_and_load(configs)

# New way
from all_functions.orchestration import ConfigManager, standard_etl_flow

result = standard_etl_flow(project_path="projects/project_a")
```

## 📋 **Configuration Updates Needed**

### **Your Existing Config Format (Still Supported)**
```yaml
project_settings:
  job_name: "my_job"
  source_type: "mssql"
  tables_to_process:
    - table_name: "customers"
      read_config:
        source_table_name: "customers"
        source_schema_name: "dbo"
      write_config:
        dest_table_name: "dim_customers"
        write_mode: "replace"
```

### **Enhanced Config Format (Recommended)**
```yaml
project_settings:
  job_name: "my_job"
  source_type: "mssql"
  
  # New orchestration settings
  flow_name: "my_job_flow"
  retry_count: 2
  retry_delay_seconds: 60
  task_runner: "sequential"
  enable_data_validation: true
  
  tables_to_process:
    - table_name: "customers"
      read_config:
        source_table_name: "customers"
        source_schema_name: "dbo"
        # Supports custom queries
        custom_query: |
          SELECT * FROM dbo.customers 
          WHERE active = 1
      
      write_config:
        dest_table_name: "dim_customers"
        write_mode: "upsert"
        upsert_keys: ["customer_id"]
      
      # New validation config
      validation_config:
        min_rows: 1
        required_columns: ["customer_id", "name"]
        null_checks:
          customer_id: false
          name: false
```

## 🚀 **Usage Examples**

### **Example 1: Using Your Existing Functions with Fixes**
```python
from all_functions.main import run_all

# This now works correctly with the bug fixes
run_all("projects/project_a", test_mode=True)
```

### **Example 2: Using New Orchestration System**
```python
from all_functions.orchestration import standard_etl_flow

# Run with enhanced monitoring and error handling
result = standard_etl_flow(
    project_path="projects/project_a",
    skip_validation=False,  # Enable data validation
    skip_cleanup=False      # Clean up intermediate files
)

print(f"Processed {result['tables_processed']} tables")
print(f"Success: {result['tables_succeeded']}, Failed: {result['tables_failed']}")
```

### **Example 3: Using CLI (Easiest)**
```bash
# Run your existing project with new orchestration
python orchestration_runner.py run --project projects/project_a

# Validate configuration first
python orchestration_runner.py validate --project projects/project_a

# Export data to Parquet
python orchestration_runner.py run --project projects/project_a --flow sql_to_parquet
```

### **Example 4: Configuration Management**
```python
from all_functions.orchestration import ConfigManager

# Load and validate configuration
config_manager = ConfigManager("projects/project_a")
project_config = config_manager.get_project_config()

print(f"Project: {project_config.job_name}")
print(f"Tables: {len(config_manager.get_table_configs())}")

# Get database configurations
source_config = config_manager.get_database_config('source')
dest_config = config_manager.get_database_config('dest')
```

## ⚠️ **Breaking Changes (None for Existing Functions)**

**Good News**: Your existing functions still work exactly the same! The fixes only correct bugs and improve reliability.

### **What Still Works**
- ✅ All your existing `config.yaml` files
- ✅ All your existing `.env` files  
- ✅ All your existing function calls
- ✅ All your existing database configurations

### **What's Enhanced**
- ✅ Better error handling and logging
- ✅ Retry logic for failed operations
- ✅ Data validation capabilities
- ✅ Rich monitoring through Prefect UI
- ✅ Multiple execution patterns (ETL, export, validation)

## 🎯 **Recommended Migration Path**

### **Week 1: Apply Bug Fixes**
1. Update your existing code with the bug fixes
2. Test existing projects to ensure they work correctly
3. No configuration changes needed

### **Week 2: Add Orchestration**
1. Try running projects through the new orchestration system
2. Use the CLI for easier execution
3. Compare results to ensure consistency

### **Week 3: Enhanced Features**
1. Add data validation configurations
2. Set up Prefect UI for monitoring
3. Explore export and batch processing features

### **Week 4: Production Deployment**
1. Update scheduling to use new orchestration
2. Set up monitoring and alerting
3. Train team on new features

## 🔧 **Troubleshooting**

### **Issue: Configuration Not Loading**
```python
# Check for YAML syntax errors
from all_functions.orchestration import ensure_legacy_compatibility

try:
    config = ensure_legacy_compatibility(your_config)
except Exception as e:
    print(f"Configuration error: {e}")
```

### **Issue: Database Connection Problems**
```python
# Test connections separately
from all_functions.orchestration import ConfigManager

config_manager = ConfigManager("projects/project_a")
try:
    source_config = config_manager.get_database_config('source')
    print("Source config loaded successfully")
except Exception as e:
    print(f"Source config error: {e}")
```

### **Issue: Table Processing Failures**
```python
# Use error context for better debugging
from all_functions.orchestration import error_context

with error_context("table processing", "customers"):
    # Your table processing code
    pass
```

## 📞 **Support**

1. **Configuration Issues**: Check YAML syntax and required fields
2. **Database Issues**: Verify connection strings and credentials
3. **Orchestration Issues**: Check Prefect installation and server status
4. **Legacy Compatibility**: Use the adapter functions for format conversion

The migration is designed to be **seamless and backward-compatible**. Your existing ETL functions are now more reliable and can optionally use the enhanced orchestration features when you're ready.

---

**🎉 Your ETL system is now more robust and ready for modern orchestration! 🎉**

