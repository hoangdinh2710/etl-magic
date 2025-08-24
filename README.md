# ETL Magic - Centralized Python ETL Orchestration Framework

A comprehensive Python-based ETL orchestration system designed to standardize data pipeline development, scheduling, and management for reporting teams. Built with Prefect for orchestration and Great Expectations for data quality validation.

## 🚀 Features

- **🔄 Prefect Orchestration**: Step-by-step flows with retries, monitoring, and parameterized execution
- **✅ Data Validation**: Integrated Great Expectations for comprehensive data quality checks
- **📋 Configuration-Driven**: YAML-based project configurations for easy management
- **🔌 Multi-Source Support**: SQL Server, Oracle, APIs, SharePoint, and file-based sources
- **📦 Reusable ETL Kit**: Shared Python package with common extraction, transformation, and loading logic
- **🏗️ Multiple Patterns**: Standard ETL, SQL-to-Parquet export, validation-only flows
- **☁️ Cloud Ready**: Future compatibility with Databricks and cloud deployment
- **📊 Rich Monitoring**: Built-in performance metrics, logging, and alerting

## 📁 Project Structure

```
etl-magic/
├── all_functions/                    # Core ETL package
│   ├── all_functions/
│   │   ├── orchestration/           # Prefect orchestration components
│   │   │   ├── __init__.py
│   │   │   ├── config_manager.py    # Enhanced configuration management
│   │   │   ├── flows.py             # Pre-built Prefect flows
│   │   │   ├── tasks.py             # Reusable Prefect tasks
│   │   │   ├── validation.py        # Great Expectations integration
│   │   │   └── flow_factory.py      # Dynamic flow creation
│   │   ├── config_loader.py         # Legacy configuration loader
│   │   ├── data_processor.py        # Core data processing logic
│   │   ├── data_reader.py           # Data extraction utilities
│   │   ├── data_writter.py          # Data loading utilities
│   │   ├── database_connector.py    # Database connection management
│   │   └── ...                      # Other utility modules
│   └── pyproject.toml               # Package configuration
├── projects/                        # Individual ETL projects
│   ├── project_a/                   # Example customer data pipeline
│   ├── sales_reporting/             # Example sales reporting pipeline
│   └── ...
├── project_templates/               # Templates for new projects
│   ├── standard_etl/                # Standard ETL pattern template
│   └── sql_to_parquet/              # Export-focused template
├── global_config.yaml               # Global system configuration
├── env.global.template              # Global environment variables template
├── orchestration_runner.py          # Main CLI for running flows
└── README.md                        # This file
```

## 🛠️ Installation & Setup

### 1. Install Dependencies

```bash
# Navigate to the ETL package directory
cd all_functions

# Install the package and dependencies
pip install -e .

# Or install directly from pyproject.toml
pip install -r requirements.txt
```

### 2. Configure Global Settings

```bash
# Copy and customize global configuration
cp env.global.template .env.global
# Edit .env.global with your database connections, credentials, etc.

# Review and customize global_config.yaml
# This contains shared settings across all projects
```

### 3. Set Up Prefect (Optional but Recommended)

```bash
# Install Prefect CLI
pip install prefect

# Start local Prefect server (for development)
prefect server start

# In another terminal, create a work pool
prefect work-pool create local-pool --type process
```

## 🚀 Quick Start

### Create a New Project

1. **Copy a template:**
```bash
cp -r project_templates/standard_etl projects/my_new_project
cd projects/my_new_project
```

2. **Configure the project:**
```bash
# Copy and edit environment variables
cp env.template .env
# Edit .env with your source database details

# Edit config.yaml with your tables and settings
vim config.yaml
```

3. **Test the configuration:**
```bash
python ../../orchestration_runner.py validate --project projects/my_new_project
```

4. **Run the pipeline:**
```bash
python ../../orchestration_runner.py run --project projects/my_new_project
```

### Using the CLI

The `orchestration_runner.py` provides a comprehensive CLI for managing ETL workflows:

```bash
# Run a single project with standard ETL flow
python orchestration_runner.py run --project projects/project_a --flow standard_etl

# Run specific tables only
python orchestration_runner.py run --project projects/project_a --tables customers,orders

# Export data to Parquet files
python orchestration_runner.py run --project projects/project_a --flow sql_to_parquet

# Run validation only
python orchestration_runner.py run --project projects/project_a --flow data_validation

# Batch process multiple projects
python orchestration_runner.py batch --projects projects/project_a,projects/sales_reporting

# List all available projects
python orchestration_runner.py list

# Validate project configuration
python orchestration_runner.py validate --project projects/project_a
```

## 📋 Configuration Guide

### Project Configuration (config.yaml)

Each project has a `config.yaml` file that defines:

- **Basic Settings**: Job name, description, source type
- **Orchestration**: Prefect flow settings, retry policies, task runners
- **Data Validation**: Great Expectations configuration
- **Tables**: Source queries, destination settings, validation rules

Example configuration:

```yaml
project_settings:
  job_name: "customer_pipeline"
  job_description: "Customer data ETL with validation"
  source_type: "mssql"
  test_mode: true
  
  # Prefect settings
  flow_name: "customer_flow"
  retry_count: 2
  task_runner: "sequential"
  
  # Data validation
  enable_data_validation: true
  
  tables_to_process:
    - table_name: "customers"
      read_config:
        source_table_name: "customers"
        source_schema_name: "dbo"
        custom_query: "SELECT * FROM dbo.customers WHERE active = 1"
      
      write_config:
        dest_table_name: "dim_customers"
        write_mode: "upsert"
        upsert_keys: ["customer_id"]
      
      validation_config:
        min_rows: 1
        required_columns: ["customer_id", "name"]
        null_checks:
          customer_id: false  # No nulls allowed
          email: true         # Nulls allowed
```

### Environment Variables (.env)

Each project has environment variables for:

- **Source Connections**: Database credentials and connection strings
- **Project Overrides**: Project-specific destination or logging settings
- **Development Settings**: Test mode flags, row limits

## 🔄 Available Flow Patterns

### 1. Standard ETL Flow

Complete pipeline: Extract → Transform → Validate → Load to Staging → Promote to Production

```python
from all_functions.orchestration import standard_etl_flow

# Configure and run
result = standard_etl_flow(
    project_path="projects/my_project",
    table_names=None,  # All tables
    skip_validation=False,
    skip_cleanup=False
)
```

### 2. SQL to Parquet Flow

Extract data and save as Parquet files for analytics or archival:

```python
from all_functions.orchestration import sql_to_parquet_flow

result = sql_to_parquet_flow(
    project_path="projects/my_project",
    table_names=["customers", "orders"],
    output_path="data/exports"
)
```

### 3. Data Validation Flow

Standalone validation of existing data:

```python
from all_functions.orchestration import data_validation_flow

result = data_validation_flow(
    project_path="projects/my_project",
    data_source="staging",  # staging, production, or parquet
    table_names=None
)
```

### 4. Custom Flows

Create custom flows using the FlowFactory:

```python
from all_functions.orchestration import FlowFactory

factory = FlowFactory()

# Create project-specific flow
custom_flow = factory.create_project_flow(
    "projects/my_project", 
    "standard_etl"
)

# Create multi-project batch flow
batch_flow = factory.create_multi_project_flow(
    ["projects/project_a", "projects/project_b"],
    parallel_execution=True
)
```

## 🎯 Data Validation with Great Expectations

The framework integrates Great Expectations for comprehensive data quality validation:

### Built-in Validations

- **Row Count Checks**: Minimum/maximum row counts
- **Column Existence**: Required columns validation  
- **Null Value Checks**: Configurable null policies per column
- **Data Type Validation**: Type checking and conversion
- **Range Validation**: Min/max values for numeric columns
- **Custom Expectations**: Advanced Great Expectations rules

### Configuration Example

```yaml
validation_config:
  min_rows: 100
  required_columns: ["id", "name", "email"]
  null_checks:
    id: false      # No nulls allowed
    name: false    # No nulls allowed  
    email: true    # Nulls allowed
  data_types:
    id: "integer"
    name: "string"
    amount: "numeric"
  range_checks:
    amount:
      min: 0
      max: 1000000
  custom_expectations:
    - expectation: "expect_column_values_to_be_unique"
      column: "id"
```

## 📊 Monitoring & Observability

### Prefect UI

Access the Prefect UI at `http://localhost:4200` (if running local server) to:

- Monitor flow executions in real-time
- View detailed logs and artifacts
- Track performance metrics
- Manage deployments and schedules

### Artifacts & Reporting

The framework automatically creates Prefect artifacts for:

- **Extraction Summary**: Row counts, processing times
- **Validation Results**: Data quality check results
- **Performance Metrics**: Processing times, throughput
- **Flow Summary**: Overall execution results

### Logging

Comprehensive logging at multiple levels:

- **Application Logs**: Detailed execution logs
- **Database Logging**: Job execution tracking in SQL Server
- **Prefect Logs**: Orchestration-level logging
- **Performance Logs**: Timing and resource usage

## 🔧 Advanced Usage

### Custom Tasks

Create custom Prefect tasks for specific business logic:

```python
from prefect import task
from all_functions.orchestration.tasks import extract_data_task

@task
def custom_transformation_task(df, business_rules):
    # Apply custom business logic
    transformed_df = apply_business_rules(df, business_rules)
    return transformed_df

# Use in custom flows
def custom_flow():
    df = extract_data_task(...)
    transformed_df = custom_transformation_task(df, rules)
    # ... continue pipeline
```

### Multiple Source Types

Configure different source types in your projects:

```yaml
# SQL Server source
source_type: "mssql"

# Oracle source  
source_type: "oracle"

# API source (future enhancement)
source_type: "api"

# File source (future enhancement)
source_type: "csv"
```

### Scheduling & Deployment

Deploy flows to Prefect for scheduling:

```bash
# Build deployment
prefect deployment build orchestration_runner.py:run_project_flow --name "daily-customer-etl"

# Apply deployment
prefect deployment apply daily-customer-etl-deployment.yaml

# Create schedule
prefect deployment set-schedule daily-customer-etl --cron "0 2 * * *"  # Daily at 2 AM
```

## 🧪 Testing & Development

### Test Mode

Enable test mode for development:

```yaml
project_settings:
  test_mode: true  # Limits data and enables debugging
```

Or use CLI flag:

```bash
python orchestration_runner.py run --project projects/my_project --test-mode
```

### Configuration Validation

Validate configurations before running:

```bash
python orchestration_runner.py validate --project projects/my_project
```

### Development Best Practices

1. **Start with Templates**: Use provided templates as starting points
2. **Test Incrementally**: Validate configs, then test with small data sets
3. **Use Test Mode**: Always develop with `test_mode: true`
4. **Validate Early**: Run validation flows before full ETL
5. **Monitor Performance**: Use Prefect UI to track execution metrics

## 🚧 Future Enhancements

### Databricks Migration Support

The framework is designed for future Databricks compatibility:

- **Spark Integration**: Tasks will support Spark DataFrame operations
- **Delta Lake**: Built-in support for Delta Lake storage format
- **Cluster Management**: Automated cluster lifecycle management
- **Unity Catalog**: Integration with Databricks Unity Catalog

### Additional Source Types

Planned support for:

- **REST APIs**: Generic API connectors with authentication
- **Cloud Storage**: Azure Blob, AWS S3, Google Cloud Storage
- **Streaming Data**: Kafka, Event Hubs integration
- **NoSQL Databases**: MongoDB, Cosmos DB connectors

### Enhanced Monitoring

- **Data Lineage**: Automatic lineage tracking and visualization
- **Cost Monitoring**: Resource usage and cost tracking
- **Anomaly Detection**: Automated data quality anomaly detection
- **Integration**: Teams, Slack, email alerting

## 🤝 Contributing

### Adding New Project Templates

1. Create a new directory in `project_templates/`
2. Add `config.yaml` and `env.template` files
3. Document the template purpose and usage
4. Test with sample data

### Extending the Framework

1. **New Tasks**: Add tasks in `all_functions/orchestration/tasks.py`
2. **New Flows**: Add flows in `all_functions/orchestration/flows.py`
3. **New Connectors**: Add source connectors in appropriate modules
4. **New Validations**: Extend `validation.py` with custom rules

### Testing Changes

```bash
# Run tests (when test suite is added)
pytest tests/

# Validate existing projects still work
python orchestration_runner.py validate --project projects/project_a

# Test CLI functionality
python orchestration_runner.py list
```

## 📞 Support & Documentation

### Getting Help

1. **Configuration Issues**: Check `global_config.yaml` and project `.env` files
2. **Connection Problems**: Verify database credentials and network access
3. **Validation Failures**: Review Great Expectations documentation
4. **Prefect Issues**: Check Prefect server status and logs

### Additional Resources

- **Prefect Documentation**: https://docs.prefect.io/
- **Great Expectations**: https://docs.greatexpectations.io/
- **SQLAlchemy**: https://docs.sqlalchemy.org/
- **Pandas**: https://pandas.pydata.org/docs/

### Common Troubleshooting

**"Failed to create database engine"**
- Check connection strings in `.env` files
- Verify database server accessibility
- Confirm credentials are correct

**"Validation failed"**
- Review validation configuration in `config.yaml`
- Check data quality in source systems
- Adjust validation thresholds if needed

**"Prefect server not available"**
- Start Prefect server: `prefect server start`
- Check Prefect API URL in configuration
- Verify network connectivity

---

## 📜 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

**🎉 Happy ETL Orchestrating!** 

For questions or support, please contact the Data Engineering team.
