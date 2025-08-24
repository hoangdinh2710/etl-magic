# Incremental Historical Data Flow

## Overview

The **Incremental Historical Data Flow** is a specialized ETL flow designed to extract historical data incrementally from Oracle or SQL Server source systems and load it into SQL Server destination databases. This flow processes data in configurable batches over specified date ranges, making it ideal for:

- **Historical data migration** from legacy systems
- **Data archival** and historical analysis
- **Compliance reporting** requiring historical data snapshots
- **Data warehouse population** with historical datasets
- **System migration** with minimal downtime

## Key Features

### 🔄 **Batch Processing**
- Configurable batch sizes (daily, weekly, monthly, or custom)
- Automatic date range splitting for optimal performance
- Progress tracking for each batch
- Error handling with configurable failure thresholds
- **Parallel processing** with configurable number of processes for improved performance

### 🗄️ **Multi-Database Support**
- **Source Systems**: Oracle and SQL Server
- **Destination**: SQL Server only (optimized for data warehousing)
- Automatic query generation for each database type
- Connection pooling and optimization

### 📊 **Data Validation**
- Built-in data quality checks
- Configurable validation rules
- Great Expectations integration
- Validation reporting and artifacts

### 📈 **Monitoring & Observability**
- Real-time progress tracking
- Performance metrics and timing
- Detailed logging and error reporting
- Prefect artifacts for monitoring

## Parallel Processing

The incremental historical data flow supports **parallel processing** to significantly improve performance for large historical datasets. Instead of processing batches sequentially, multiple batches can be processed simultaneously.

### **How It Works**
- **Sequential Mode** (default): Process one batch at a time
- **Parallel Mode**: Process multiple batches simultaneously using thread pools
- **Automatic Detection**: Parallel processing is automatically enabled when `max_parallel_processes > 1` and there are multiple batches

### **Performance Benefits**
- **2-4x faster** processing for large date ranges
- **Better resource utilization** of CPU and I/O
- **Reduced total processing time** for historical data extraction
- **Scalable performance** based on system resources

### **Configuration Options**
```yaml
# In your project configuration
historical_processing:
  enable_parallel_processing: true
  max_parallel_processes: 4  # Number of parallel processes
  parallel_processing_threshold: 2  # Min batches to enable parallel processing
```

### **Recommended Settings**
| Use Case | Recommended Parallel Processes | Reasoning |
|----------|-------------------------------|-----------|
| Small datasets (< 1 year) | 1-2 | Minimal benefit, avoid overhead |
| Medium datasets (1-5 years) | 2-4 | Good balance of performance and resource usage |
| Large datasets (5+ years) | 4-8 | Maximum performance for very large extractions |
| Resource-constrained systems | 1-2 | Avoid overwhelming system resources |

## Architecture

```
Source Database (Oracle/SQL Server)
           ↓
    Incremental Historical Flow
           ↓
    Batch Processing Engine
           ↓
    Data Extraction & Transformation
           ↓
    Staging Layer (SQL Server)
           ↓
    Production Layer (SQL Server)
```

## Prerequisites

### 1. **Database Connections**
- **Source Database**: Oracle or SQL Server with appropriate permissions
- **Destination Database**: SQL Server with write permissions
- **ODBC Drivers**: SQL Server ODBC Driver 17+ (for SQL Server connections)
- **Oracle Client**: Oracle Instant Client (for Oracle connections)

### 2. **Python Dependencies**
```bash
pip install -r requirements.txt
```

### 3. **Configuration Files**
- Project configuration (`config.yaml`)
- Environment variables (`env.yaml`)
- Global configuration (`global_config.yaml`)

## Quick Start

### 1. **Create Project Configuration**

Copy the template configuration:
```bash
cp -r project_templates/incremental_historical projects/my_historical_project
```

### 2. **Configure Environment Variables**

Edit `projects/my_historical_project/env.yaml`:
```yaml
# Source Database (Oracle)
SOURCE_DATABASE_TYPE=oracle
SOURCE_ORACLE_USER=your_username
SOURCE_ORACLE_PASSWORD=your_password
SOURCE_ORACLE_DSN=host:port/service_name

# Destination Database (SQL Server)
DEST_DATABASE_TYPE=mssql
DEST_MSSQL_SERVER_NAME=your_server
DEST_MSSQL_DATABASE_NAME=your_database
DEST_MSSQL_USER=your_username
DEST_MSSQL_PASSWORD=your_password
```

### 3. **Configure Tables**

Edit `projects/my_historical_project/config.yaml`:
```yaml
tables_to_process:
  - table_name: "sales_transactions"
    read_config:
      source_table_name: "sales_transactions"
      source_schema_name: "dbo"
      dt_column: "transaction_date"  # Critical: datetime column for incremental processing
    write_config:
      dest_table_name: "sales_transactions_historical"
      write_mode: "append"
```

### 4. **Run the Flow**

```python
from all_functions.orchestration.flows import incremental_historical_data_flow

# Basic usage
results = incremental_historical_data_flow(
    project_path="projects/my_historical_project",
    start_date="2020-01-01",
    end_date="2023-12-31",
    batch_size_days=30
)

# Advanced usage with specific tables
results = incremental_historical_data_flow(
    project_path="projects/my_historical_project",
    table_names=["sales_transactions", "customer_orders"],
    start_date="2023-01-01",
    end_date="2023-12-31",
    batch_size_days=7,
    skip_validation=False,
    skip_cleanup=False
)
```

## Configuration Reference

### **Project Configuration (`config.yaml`)**

#### **Basic Settings**
```yaml
project_settings:
  job_name: "historical_data_etl"
  test_mode: true  # Set to false for production
  flow_name: "incremental_historical_data_flow"
  task_runner: "sequential"  # Recommended for historical data
```

#### **Table Configuration**
```yaml
tables_to_process:
  - table_name: "example_table"
    read_config:
      source_table_name: "source_table"
      source_schema_name: "dbo"
      dt_column: "created_date"  # Required for incremental processing
      custom_query: |  # Optional: custom SQL with business logic
        SELECT * FROM dbo.source_table
        WHERE created_date IS NOT NULL
          AND status = 'active'
    
    write_config:
      dest_table_name: "target_table"
      write_mode: "append"  # append, replace, upsert
      
    validation_config:
      min_rows: 0  # Allow empty batches
      allow_empty: true
      required_columns: ["id", "created_date"]
      null_checks:
        id: false
        created_date: false
```

#### **Historical Processing Settings**
```yaml
historical_processing:
  default_start_date: "2020-01-01"
  default_batch_size_days: 30
  enable_parallel_processing: false
  continue_on_batch_failure: true
  max_batch_failures: 5
```

### **Environment Variables (`env.yaml`)**

#### **Database Connections**
```yaml
# Oracle Source
SOURCE_DATABASE_TYPE=oracle
SOURCE_ORACLE_USER=username
SOURCE_ORACLE_PASSWORD=password
SOURCE_ORACLE_DSN=host:port/service_name
SOURCE_ORACLE_CLIENT_LIB_DIR=C:\\oracle\\instantclient_21_8

# SQL Server Source
SOURCE_DATABASE_TYPE=mssql
SOURCE_MSSQL_SERVER_NAME=server_name
SOURCE_MSSQL_DATABASE_NAME=database_name
SOURCE_MSSQL_USER=username
SOURCE_MSSQL_PASSWORD=password

# SQL Server Destination
DEST_DATABASE_TYPE=mssql
DEST_MSSQL_SERVER_NAME=server_name
DEST_MSSQL_DATABASE_NAME=database_name
DEST_MSSQL_USER=username
DEST_MSSQL_PASSWORD=password
```

#### **Processing Parameters**
```yaml
HISTORICAL_START_DATE=2020-01-01
HISTORICAL_END_DATE=  # Leave empty for current date
HISTORICAL_BATCH_SIZE_DAYS=30
TEST_MODE=true
ENABLE_DATA_VALIDATION=true
```

## Usage Examples

### **Example 1: Basic Historical Extraction**
```python
# Extract 3 years of data in monthly batches
results = incremental_historical_data_flow(
    project_path="projects/historical_sales",
    start_date="2020-01-01",
    end_date="2023-12-31",
    batch_size_days=30,
    max_parallel_processes=1  # Sequential processing
)
```

### **Example 2: Large Historical Range with Small Batches**
```python
# Extract 10 years of data in weekly batches for better performance
results = incremental_historical_data_flow(
    project_path="projects/historical_sales",
    start_date="2013-01-01",
    end_date="2023-12-31",
    batch_size_days=7,
    max_parallel_processes=4,  # Use 4 parallel processes
    skip_validation=True  # Skip validation for faster processing
)
```

### **Example 3: Recent Data with Daily Batches**
```python
# Extract last 90 days with daily batches
from datetime import datetime, timedelta

end_date = datetime.now().strftime("%Y-%m-%d")
start_date = (datetime.now() - timedelta(days=90)).strftime("%Y-%m-%d")

results = incremental_historical_data_flow(
    project_path="projects/recent_sales",
    start_date=start_date,
    end_date=end_date,
    batch_size_days=1,
    max_parallel_processes=2,  # Use 2 parallel processes for daily batches
    table_names=["sales_transactions"]  # Process specific table only
)
```

### **Example 4: High-Performance Parallel Processing**
```python
# Extract 15 years of data with maximum parallel processing
results = incremental_historical_data_flow(
    project_path="projects/historical_sales",
    start_date="2008-01-01",
    end_date="2023-12-31",
    batch_size_days=30,
    max_parallel_processes=8,  # Maximum parallel processing
    skip_validation=True,  # Skip validation for maximum speed
    skip_cleanup=True  # Keep intermediate files for analysis
)
```

### **Example 5: Custom Date Ranges with Parallel Processing**
```python
# Extract specific date ranges for different tables with parallel processing
table_configs = {
    "sales_transactions": {
        "start_date": "2020-01-01",
        "end_date": "2023-12-31",
        "batch_size_days": 30,
        "max_parallel_processes": 4
    },
    "customer_orders": {
        "start_date": "2022-01-01",
        "end_date": "2023-12-31",
        "batch_size_days": 7,
        "max_parallel_processes": 2
    }
}

for table_name, config in table_configs.items():
    results = incremental_historical_data_flow(
        project_path="projects/historical_data",
        table_names=[table_name],
        start_date=config["start_date"],
        end_date=config["end_date"],
        batch_size_days=config["batch_size_days"],
        max_parallel_processes=config["max_parallel_processes"]
    )
```

## Performance Optimization

### **Batch Size Recommendations**

| Data Volume | Recommended Batch Size | Reasoning |
|-------------|----------------------|-----------|
| Small (< 1M rows/day) | 30 days | Efficient for monthly reporting |
| Medium (1M-10M rows/day) | 7 days | Balance between performance and memory |
| Large (> 10M rows/day) | 1-3 days | Avoid memory issues and timeouts |

### **Database-Specific Optimizations**

#### **Oracle Source**
- Use appropriate Oracle client (Thin/Thick mode)
- Consider partitioning for large tables
- Use parallel hints for large queries

#### **SQL Server Source**
- Ensure proper indexing on date columns
- Use appropriate isolation levels
- Consider read-only replicas for historical data

#### **SQL Server Destination**
- Enable bulk insert operations
- Use appropriate table partitioning
- Consider columnstore indexes for analytical workloads

### **Memory and Resource Management**
```yaml
# In your project configuration
historical_processing:
  max_concurrent_batches: 1  # Keep low for historical data
  enable_parallel_processing: false  # Avoid overwhelming source systems
  
# Connection pooling
destination_database:
  connection_pool_size: 10
  connection_timeout: 300
  bulk_insert_batch_size: 10000
```

## Parallel Processing Best Practices

### **When to Use Parallel Processing**
- ✅ **Large historical datasets** (5+ years of data)
- ✅ **Multiple batches** (4+ batches to process)
- ✅ **Sufficient system resources** (CPU, memory, database connections)
- ✅ **Non-time-critical operations** (can handle some overhead)

### **When to Avoid Parallel Processing**
- ❌ **Small datasets** (< 1 year, few batches)
- ❌ **Resource-constrained systems** (limited CPU/memory)
- ❌ **Database connection limits** (source system can't handle multiple connections)
- ❌ **Time-critical operations** (need predictable performance)

### **Optimal Configuration**
```yaml
# For different scenarios
historical_processing:
  # Small datasets: Sequential processing
  max_parallel_processes: 1
  
  # Medium datasets: Moderate parallel processing
  max_parallel_processes: 4
  
  # Large datasets: High parallel processing
  max_parallel_processes: 8
  
  # Very large datasets: Maximum parallel processing
  max_parallel_processes: 12
```

### **Performance Tuning Tips**
1. **Start conservative**: Begin with 2-4 parallel processes
2. **Monitor resources**: Watch CPU, memory, and database connection usage
3. **Adjust batch size**: Smaller batches work better with parallel processing
4. **Test incrementally**: Increase parallel processes gradually while monitoring performance
5. **Consider source limitations**: Some databases have connection limits or performance degradation with multiple concurrent queries

## Error Handling and Monitoring

### **Batch Failure Handling**
```yaml
historical_processing:
  continue_on_batch_failure: true  # Continue processing other batches
  max_batch_failures: 5  # Stop after 5 consecutive failures
  alert_on_batch_failure: true
```

### **Monitoring and Alerting**
```yaml
monitoring_settings:
  enable_batch_progress_tracking: true
  performance_threshold_minutes: 60
  alert_on_failure: true
  max_consecutive_failures: 3
```

### **Logging and Artifacts**
The flow automatically creates:
- **Progress tracking** for each batch
- **Performance metrics** and timing information
- **Validation results** and data quality reports
- **Error logs** with detailed failure information
- **Prefect artifacts** for monitoring and alerting

## Troubleshooting

### **Common Issues**

#### **1. Database Connection Failures**
```bash
# Check database connectivity
python -c "
from all_functions.database_connector import create_database_engine
config = {'database_type': 'mssql', 'mssql_server_name': 'server', ...}
engine = create_database_engine(config)
print('Connection successful' if engine else 'Connection failed')
"
```

#### **2. Date Column Issues**
```yaml
# Ensure dt_column is properly configured
read_config:
  dt_column: "created_date"  # Must be a valid datetime column
  # Verify column exists and has proper data type
```

#### **3. Memory Issues with Large Batches**
```yaml
# Reduce batch size for large datasets
historical_processing:
  default_batch_size_days: 7  # Reduce from 30 to 7 days
```

#### **4. Performance Issues**
```yaml
# Optimize for performance
historical_processing:
  enable_parallel_processing: false  # Keep sequential for historical data
  max_concurrent_batches: 1
  
# Skip validation for faster processing
TEST_MODE=false
ENABLE_DATA_VALIDATION=false
```

### **Debug Mode**
```yaml
development_settings:
  enable_debug_mode: true
  enable_profiling: true
  test_row_limit: 1000  # Limit rows for testing
```

## Best Practices

### **1. Planning and Design**
- **Assess data volume** before setting batch sizes
- **Plan for data growth** and adjust configurations accordingly
- **Consider business hours** and system maintenance windows
- **Test with small date ranges** before running large extractions

### **2. Configuration Management**
- **Use environment variables** for sensitive information
- **Version control** your configuration files
- **Document** any custom queries or business logic
- **Test configurations** in development before production

### **3. Performance Optimization**
- **Start with larger batch sizes** and reduce if needed
- **Monitor memory usage** and adjust accordingly
- **Use appropriate database indexes** on date columns
- **Consider data partitioning** for very large tables

### **4. Monitoring and Maintenance**
- **Set up alerts** for batch failures
- **Monitor processing times** and adjust batch sizes
- **Regularly review** validation results and data quality
- **Archive old intermediate files** to save storage

### **5. Security and Compliance**
- **Use encrypted connections** for sensitive data
- **Implement proper access controls** and audit logging
- **Follow data retention policies** for historical data
- **Consider data masking** for sensitive information

## Support and Resources

### **Documentation**
- [Framework Summary](FRAMEWORK_SUMMARY.md)
- [Getting Started Guide](GETTING_STARTED.md)
- [Migration Guide](MIGRATION_GUIDE.md)

### **Examples**
- [Incremental Historical Example](examples/incremental_historical_example.py)
- [Project Templates](project_templates/incremental_historical/)

### **Configuration Files**
- [Global Configuration](global_config.yaml)
- [Project Template](project_templates/incremental_historical/config.yaml)
- [Environment Template](project_templates/incremental_historical/env.template)

## Contributing

To contribute to the Incremental Historical Data Flow:

1. **Fork the repository**
2. **Create a feature branch**
3. **Make your changes**
4. **Add tests** for new functionality
5. **Submit a pull request**

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.
