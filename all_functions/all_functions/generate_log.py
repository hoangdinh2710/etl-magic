from sqlalchemy import text
from datetime import datetime
from datetime import timezone
import time
import uuid
import pandas as pd
from .database_connector import create_database_engine

def log_job_event_to_mssql_old_method(configs, status, error_message=''):
    # Define value
    current_timestamp = datetime.now(timezone.utc)

    # Insert dataframe into SQL Server
    logging_config = configs.get("logging_config", {})
    logging_engine = create_database_engine(logging_config)
    
    # Define the table name and schema
    project_name = configs.get('job_name')
    process_name = logging_config.get('mssql_table_name')

    # Customize log message
    log_message = f"Task {process_name} status: {status}"

    # Create a connection to the SQL Server database
    connection = logging_engine.connect()
  
    # Execute merge statement
    sql_query = text('''
        INSERT INTO [STAGE].[LOG_DATA]
        ( -- Columns to insert data into
        [LOG_DT]
        ,[LOG_MESSAGE]
        ,[PROJECT_NAME]
        ,[PROCESS_NAME]
        ,[STATUS]
        ,[ERROR_MESSAGE]
        )
        VALUES
        ( -- First row: values for the columns in the list above
        '{0}', 
        '{1}', 
        '{2}', 
        '{3}',
        '{4}',
        '{5}'
        )

        '''.format(current_timestamp,log_message,project_name,process_name, status, error_message ))

    # Execute a raw SQL statement
    connection.execute(sql_query)

    # Close connection
    connection.close()

def log_job_event_to_mssql(configs, job_id, job_name, status, user, job_type = "local_python_scripts", workspace_id="unknown", message='', start_time=None, duration_seconds=None):

    """
    Logs job events to a Parquet file and uploads it to the SQL Server database.
    """

    if configs is None:
        print("No configs provided, skipping logging to file.")
        return

    run_id = str(uuid.uuid4())  # Generate a unique run ID
    #current_timestamp = datetime.now(timezone.utc) 
    current_timestamp =  time.time()

    # If start_time or end_time are not provided, use the current time
    if status == 'started':
        logical_start_time = current_timestamp
        logical_end_time = None
    if status == 'success' or status == 'failed':
        logical_start_time = start_time
        logical_end_time = current_timestamp

    # Define the column names
    columns = [
        "JOB_ID",
        "JOB_NAME",
        "JOB_TYPE",
        "RUN_ID",
        "STATUS",
        "MESSAGE",
        "USER",
        "START_TIME",
        "END_TIME",
        "DURATION_SECONDS",
        "WORKSPACE_ID"
    ]

    # Create some sample data for the DataFrame
    # Ensure the data types are appropriate for each column
    data = {
        "JOB_ID": f'local_py_{job_id}',
        "JOB_NAME": job_name,
        "JOB_TYPE": job_type, 
        "RUN_ID": run_id,
        "STATUS": status,
        "MESSAGE": message,
        "USER": user,
        "START_TIME": logical_start_time,
        "END_TIME": logical_end_time,
        "DURATION_SECONDS": duration_seconds,
        "WORKSPACE_ID": workspace_id
    }

    # This function is a placeholder for the actual logging logic
    print(f"Logging job event: {job_id}, {job_name}, {status}, {user}, {workspace_id}, {message}, {logical_start_time}, {logical_end_time}, {duration_seconds}")
    # Create the DataFrame
    df = pd.DataFrame(data, columns=columns, index=[0])

    # Convert timestamp columns to datetime format
    if duration_seconds:
        df['DURATION_SECONDS'] = int(duration_seconds)
    if logical_start_time:
        df['START_TIME'] = pd.to_datetime(logical_start_time, unit='s').strftime('%Y-%m-%d %H:%M:%S.%f')
    if logical_end_time:
        df['END_TIME'] = pd.to_datetime(logical_end_time, unit='s').strftime('%Y-%m-%d %H:%M:%S.%f')

    # Insert dataframe into SQL Server
    logging_config = configs.get("logging_config", {})
    logging_engine = create_database_engine(logging_config)
    
    # Define the table name and schema
    table_name = logging_config.get('mssql_table_name')
    schema_name = logging_config.get('mssql_schema_name')
    print(f"Logging to table: {table_name}, schema: {schema_name}")

    # Create a connection to the SQL Server database
    connection = logging_engine.connect()

    if(table_name and schema_name and logging_config):

        # Write the DataFrame to the SQL Server table
        df.to_sql(              
            name=table_name,
            con=connection,
            schema=schema_name,
            if_exists='append',  # Append to the table if it exists
            index=False 
            )
        
    else:
        print('CRITICAL: No table name or schema name provided in logging_config.')

def run_with_logging(configs, job_id, job_name, job_fn, user="unknown", workspace_id="unknown", **kwargs):

    start = time.time()
    log_job_event_to_mssql(configs,job_id, job_name, "started",user, workspace_id=workspace_id)
    try:
        # Execute the job function
        job_fn
        # If sucessful, log success
        log_job_event_to_mssql(configs,job_id, job_name, "success",user, start_time= start, duration_seconds=time.time() - start, workspace_id=workspace_id)
        # If successful, log success using old method, remove this part later when migrating to new log method
        log_job_event_to_mssql_old_method(configs, status='success')
    except Exception as e:
        # If an error occurs, log failure
        log_job_event_to_mssql(configs,job_id, job_name, "failed",user, message=str(e), start_time= start, duration_seconds=time.time() - start, workspace_id=workspace_id)
        # If an error occurs, log failure using old method, remove this part later when migrating to new log method
        log_job_event_to_mssql_old_method(configs, status='failed', error_message=str(e))
        raise
    