# Getting Started with ETL Magic

This guide will walk you through setting up and running your first ETL pipeline using the ETL Magic orchestration framework.

## 📋 Prerequisites

- Python 3.11+ installed
- Access to SQL Server databases (source and destination)
- Git installed (for cloning the repository)
- Basic familiarity with YAML configuration files

## 🚀 Step-by-Step Setup

### Step 1: Installation

1. **Clone or download the ETL Magic framework**
2. **Install the ETL package:**

```bash
cd etl-magic/all_functions
pip install -e .
```

This installs the ETL package in development mode with all dependencies including Prefect and Great Expectations.

### Step 2: Global Configuration

1. **Set up global environment variables:**

```bash
# Copy the template
cp env.global.template .env.global

# Edit with your actual values
notepad .env.global  # Windows
# or
vim .env.global      # Linux/Mac
```

Key variables to configure:
```bash
# Destination database (where processed data goes)
DEST_MSSQL_SERVER_NAME=your-datawarehouse-server.com
DEST_MSSQL_DATABASE_NAME=DataWarehouse
DEST_MSSQL_USER=etl_service_account
DEST_MSSQL_PASSWORD=your_secure_password

# Logging database
LOGGING_MSSQL_SERVER_NAME=your-datawarehouse-server.com
LOGGING_MSSQL_DATABASE_NAME=ETL_Logging
```

2. **Review global configuration:**

Open `global_config.yaml` and adjust settings like:
- Oracle client paths (if using Oracle)
- SQL Server driver settings
- Default retry policies
- Storage paths

### Step 3: Create Your First Project

1. **Copy a project template:**

```bash
cp -r project_templates/standard_etl projects/my_first_project
cd projects/my_first_project
```

2. **Configure environment variables:**

```bash
# Copy the template
cp env.template .env

# Edit with your source database details
notepad .env  # Windows
```

Configure your source database:
```bash
# Source database (where your data comes from)
SOURCE_MSSQL_SERVER_NAME=your-source-server.com
SOURCE_MSSQL_DATABASE_NAME=SourceDB
SOURCE_MSSQL_USER=readonly_user
SOURCE_MSSQL_PASSWORD=readonly_password

# Enable test mode for initial setup
TEST_MODE=true
TEST_ROW_LIMIT=100
```

3. **Configure your tables and logic:**

Edit `config.yaml` to define your ETL pipeline:

```yaml
project_settings:
  job_name: "my_first_etl"
  job_description: "My first ETL pipeline"
  source_type: "mssql"
  test_mode: true
  
  tables_to_process:
    - table_name: "customers"
      read_config:
        source_table_name: "customers"
        source_schema_name: "dbo"
        # Start with a simple query
        custom_query: |
          SELECT TOP 100
            customer_id,
            first_name,
            last_name,
            email,
            created_date
          FROM dbo.customers
          WHERE active = 1
      
      write_config:
        dest_table_name: "dim_customers"
        write_mode: "replace"
      
      validation_config:
        min_rows: 1
        required_columns:
          - "customer_id"
          - "first_name"
          - "last_name"
        null_checks:
          customer_id: false  # No nulls allowed
          first_name: false   # No nulls allowed
          email: true         # Nulls allowed
```

### Step 4: Validate Your Configuration

Before running the pipeline, validate your configuration:

```bash
cd ../..  # Back to root directory
python orchestration_runner.py validate --project projects/my_first_project
```

You should see output like:
```
🔍 Validating project configuration: projects/my_first_project
✅ Configuration validation successful!
📋 Project: my_first_etl
📊 Tables configured: 1
🔄 Flow: my_first_etl_flow
🧪 Test mode: True
✨ Data validation: True
```

### Step 5: Run Your First Pipeline

Now run your ETL pipeline:

```bash
python orchestration_runner.py run --project projects/my_first_project
```

You should see detailed output showing:
- Database connections being established
- Data extraction progress
- Validation results
- Data loading to staging and production
- Summary of results

### Step 6: Optional - Set Up Prefect UI

For enhanced monitoring and visualization:

1. **Install Prefect server:**

```bash
pip install prefect
```

2. **Start the Prefect server:**

```bash
# In a new terminal window
prefect server start
```

3. **Create a work pool:**

```bash
# In another terminal
prefect work-pool create local-pool --type process
```

4. **Access the UI:**

Open your browser to `http://localhost:4200` to see the Prefect dashboard.

5. **Run your pipeline again:**

```bash
python orchestration_runner.py run --project projects/my_first_project
```

Now you'll see detailed flow execution in the Prefect UI with:
- Real-time execution status
- Task-level logs and metrics
- Data validation results
- Performance artifacts

## 🧪 Testing and Validation

### Test with Sample Data

Start with small datasets to verify your pipeline:

1. **Use test mode:**
```yaml
project_settings:
  test_mode: true  # Enables row limits and additional logging
```

2. **Limit data in queries:**
```sql
SELECT TOP 100 * FROM source_table  -- SQL Server
SELECT * FROM source_table WHERE ROWNUM <= 100  -- Oracle
```

3. **Run validation only:**
```bash
python orchestration_runner.py run --project projects/my_first_project --flow data_validation
```

### Common First-Time Issues

**Connection Errors:**
- Verify database server names and ports
- Check firewall settings
- Confirm credentials are correct
- Test connection with SQL client first

**Permission Errors:**
- Ensure source account has read permissions
- Ensure destination account has write permissions
- Check schema-level permissions

**Configuration Errors:**
- Validate YAML syntax (use YAML validator online)
- Check indentation (YAML is sensitive to spaces)
- Verify all required fields are present

## 📊 Understanding the Output

### Successful Run Output

```
🚀 Starting ETL orchestration for project: projects/my_first_project
📋 Flow type: standard_etl
📊 Processing specific tables: None

Starting data extraction for table: customers
Extracted 95 rows and 5 columns from customers
Starting data transformation for table: customers
Transformation completed for customers
Starting data validation for table: customers
Data validation PASSED for customers
Loading data to staging for table: customers
Successfully loaded 95 rows to staging for customers
Promoting data to production for table: customers
Successfully promoted data to production for customers

==================================================
🎯 EXECUTION SUMMARY
==================================================
📊 Tables processed: 1
✅ Successful: 1
❌ Failed: 0

✨ Orchestration completed!
```

### What Happened

1. **Extract**: Data was read from your source database
2. **Transform**: Basic transformations were applied (column mapping, etc.)
3. **Validate**: Great Expectations checked data quality
4. **Load to Staging**: Data was written to staging schema
5. **Promote to Production**: Data was moved to production schema
6. **Summary**: Results were logged and displayed

## 🔄 Next Steps

### Expand Your Pipeline

1. **Add More Tables:**
```yaml
tables_to_process:
  - table_name: "customers"
    # ... existing config
  
  - table_name: "orders"
    read_config:
      source_table_name: "orders"
      source_schema_name: "dbo"
    write_config:
      dest_table_name: "fact_orders"
      write_mode: "append"
```

2. **Add Complex Validations:**
```yaml
validation_config:
  range_checks:
    order_amount:
      min: 0
      max: 100000
  custom_expectations:
    - expectation: "expect_column_values_to_be_unique"
      column: "order_id"
```

3. **Enable Production Mode:**
```yaml
project_settings:
  test_mode: false  # Remove row limits and test restrictions
```

### Explore Different Flow Patterns

1. **SQL to Parquet Export:**
```bash
python orchestration_runner.py run --project projects/my_first_project --flow sql_to_parquet
```

2. **Validation Only:**
```bash
python orchestration_runner.py run --project projects/my_first_project --flow data_validation
```

3. **Batch Processing:**
```bash
python orchestration_runner.py batch --projects projects/my_first_project,projects/another_project
```

### Set Up Scheduling

1. **Using Task Scheduler (Windows):**
   - Create a basic task that runs `orchestration_runner.py`
   - Set desired schedule (daily, hourly, etc.)

2. **Using Prefect Deployments:**
   - Deploy flows to Prefect server
   - Use Prefect's scheduling capabilities
   - Monitor through Prefect UI

## 🆘 Getting Help

### Check the Logs

If something goes wrong, check:

1. **Console output** - immediate error messages
2. **Log files** - detailed execution logs in `logs/` directory
3. **Prefect UI** - task-level details and artifacts

### Common Commands for Troubleshooting

```bash
# Validate configuration
python orchestration_runner.py validate --project projects/my_first_project

# List all projects
python orchestration_runner.py list

# Run with specific tables only
python orchestration_runner.py run --project projects/my_first_project --tables customers

# Skip validation for testing
python orchestration_runner.py run --project projects/my_first_project --skip-validation
```

### Support Resources

- **README.md** - Complete framework documentation
- **Project Templates** - Examples in `project_templates/`
- **Sample Projects** - Working examples in `projects/`
- **Configuration References** - Detailed YAML configuration guides

---

🎉 **Congratulations!** You've successfully set up and run your first ETL pipeline with ETL Magic. You're now ready to build more complex data pipelines and explore the full capabilities of the framework.
