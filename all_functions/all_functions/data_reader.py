# data_extractor.py
import os
from typing import Dict, Optional, Any
import pandas as pd
import oracledb

def generate_select_query(table_config: Dict[str, Any]) -> Optional[str]:
    """
    Generates a SELECT query based on the processing type defined in the table config.
    Supports both SQL Server and Oracle databases.

    Args:
        table_config: A dictionary containing the following keys:
            - engine_type: str, either 'mssql' or 'oracle'
            - source_table_full_name: str, full name of the source table
            - read_type: str, one of ['full_load', 'incremental_load', 'full_incremental_load']
            - test_mode: bool, whether to run in test mode
            - custom_query: Optional[str], custom SQL query if provided
            - dt_column: Optional[str], datetime column for incremental loads
            - last_period: Optional[int], days to look back for incremental_load
            - prev_period: Optional[int], start days to look back for full_incremental_load
            - next_period: Optional[int], end days to look back for full_incremental_load

    Returns:
        str: Generated SQL query, or None if there was an error
    """
    try:

        engine_type = table_config.get("engine_type")  # Default to db_type if not specified

        if engine_type not in ['mssql', 'oracle']:
            raise ValueError("Unsupported database type. Use 'mssql' or 'oracle'.")
        if engine_type == 'mssql':
            query = generate_select_query_mssql(table_config)
        elif engine_type == 'oracle':
            query = generate_select_query_oracle(table_config)
        return query
    except Exception as e:
        print(f"ERROR generating query for table {table_config.get('table_name', 'unknown')}: {e}")
        return None

def generate_select_query_mssql(table_config: Dict[str, Any]) -> str:
    """
    Generates a SELECT query for MSSQL based on the table configuration.

    Args:
        table_config: A dictionary containing configuration for query generation:
            - test_mode: bool, whether to run in test mode
            - source_table_full_name: str, full name of the source table
            - read_type: str, one of ['full_load', 'incremental_load', 'full_incremental_load']
            - custom_query: Optional[str], custom SQL query if provided
            - dt_column: Optional[str], datetime column for incremental loads
            - last_period: Optional[int], days to look back for incremental_load
            - prev_period: Optional[int], start days to look back for full_incremental_load
            - next_period: Optional[int], end days to look back for full_incremental_load

    Returns:
        str: Generated SQL query for MSSQL
    """
    test_mode = table_config.get('test_mode')
    full_table_name = table_config.get("source_table_full_name")
    read_type = table_config.get("read_type")
    custom_query = table_config.get("custom_query")
    dt_column = table_config.get("dt_column")
    last_period = table_config.get("last_period")
    prev_period = table_config.get("prev_period")
    next_period = table_config.get("next_period")

    if test_mode and custom_query:
        print('Reading data on test mode from custom query')
        return f"SELECT TOP 10 FROM ({custom_query}) AS DATA"
    
    if test_mode==True:
        print('Reading data on test mode')
        return f"SELECT TOP 10 * FROM {full_table_name}"

    if custom_query:
        print(f"Reading data using provided custom query for {full_table_name}.")
        return custom_query

    if read_type == "full_load":
        print(f"Reading data  using full load query for {full_table_name}.")
        return f"SELECT * FROM {full_table_name}"
        
    if read_type == "incremental_load" and dt_column and last_period is not None:
        print(f"Reading data using incremental load query for {full_table_name}.")
        return f"SELECT * FROM {full_table_name} WHERE {dt_column} >= DATEADD(DAY, -{last_period}, GETDATE())"
        
    if read_type == "full_incremental_load" and dt_column and prev_period is not None and next_period is not None:
        print(f"Reading data  using full incremental load query for {full_table_name}.")
        return f"SELECT * FROM {full_table_name} WHERE {dt_column} < DATEADD(DAY, -{prev_period}, GETDATE()) AND {dt_column} >= DATEADD(DAY, -{next_period}, GETDATE())"
    else:
        # Default to a test query if conditions for other types aren't met
        print(f"Reading data  on test query for {full_table_name}.")
        return f"SELECT TOP 10 * FROM {full_table_name}"

def generate_select_query_oracle(table_config: Dict[str, Any]) -> str:
    """
    Generates a SELECT query for Oracle based on the table configuration.

    Args:
        table_config: A dictionary containing configuration for query generation:
            - test_mode: bool, whether to run in test mode
            - source_table_full_name: str, full name of the source table
            - read_type: str, one of ['full_load', 'incremental_load', 'full_incremental_load']
            - custom_query: Optional[str], custom SQL query if provided
            - dt_column: Optional[str], datetime column for incremental loads
            - last_period: Optional[int], days to look back for incremental_load
            - prev_period: Optional[int], start days to look back for full_incremental_load
            - next_period: Optional[int], end days to look back for full_incremental_load

    Returns:
        str: Generated SQL query for Oracle
    """
    test_mode = table_config.get('test_mode')
    full_table_name = table_config.get("source_table_full_name")
    read_type = table_config.get("read_type", "test")
    dt_column = table_config.get("dt_column")
    last_period = table_config.get("last_period")
    custom_query = table_config.get("custom_query")
    prev_period = table_config.get("prev_period")
    next_period = table_config.get("next_period")
    
    if test_mode and custom_query:
        print('Reading data on test mode from custom query')
        return f"SELECT * FROM ({custom_query}) WHERE ROWNUM <= 10"
    
    if test_mode==True:
        print('Reading data on test mode')
        return f"SELECT * FROM {full_table_name} WHERE ROWNUM <= 10"
    
    if custom_query:
        print(f"Reading data using provided custom query.")
        return custom_query
    
    if read_type == "full_load":
        print(f"Reading data using full load query for {full_table_name}.")
        return f"SELECT * FROM {full_table_name}"
        
    if read_type == "incremental_load" and dt_column and last_period is not None:
        print(f"Reading data using incremental load query for {full_table_name}.")   
        return f"SELECT * FROM {full_table_name} WHERE {dt_column} >= (sysdate - {last_period})"
        
    if read_type == "full_incremental_load" and dt_column and prev_period is not None and next_period is not None:
        print(f"Reading data using full incremental load query for {full_table_name}.")
        return f"SELECT * FROM {full_table_name} WHERE {dt_column} < (sysdate - {prev_period}) AND {dt_column} >= (sysdate - {next_period})"
    
    else:
        # Default to a test query if conditions for other types aren't met
        print(f"Reading data using defaulting test query for {full_table_name}.")
        return f"SELECT * FROM {full_table_name} WHERE ROWNUM <= 10"

def process_and_extract_data(engine: Any, table_config: Dict[str, Any], batch_local_file: Optional[str] = None) -> Optional[pd.DataFrame]:
    """
    Processes a single table: fetches data using the provided configuration.
    
    Args:
        engine: SQLAlchemy engine instance for database connection
        table_config: A dictionary containing:
            - read_config: Dict containing query configuration
            - test_mode: bool, whether to run in test mode
            - source_table_full_name: str, name of the table to query
            - custom_query: Optional[str], custom SQL query if provided
        batch_local_file: Optional path to save batch results
    
    Returns:
        Optional[pd.DataFrame]: DataFrame containing the query results, or None on failure
    """

    read_config = table_config.get("read_config", {})

    read_config['test_mode'] = table_config.get('test_mode', True)  # Default to True if not set

    if not read_config:
        print(f"ERROR: Skipping table {read_config.get('source_table_full_name', 'unknown')} due to missing read_config.")
        return None
    
    table_name = read_config.get("source_table_full_name")

    custom_query = read_config.get("custom_query", None)

    read_config['engine_type'] = engine.dialect.name

    print(f"\nProcessing table: {table_name}...")

    query = generate_select_query(read_config)

    with engine.connect() as connection:
        if custom_query:
            try:
                print(f"  Executing test custom query for {table_name}...")
                df = pd.read_sql_query(query, connection)
                return df
            except Exception as e:
                print(f"  ERROR executing test custom query for {table_name}: {e}. Using default custom query instead.")   

            try:
                print(f"  Cannot execute test custom query for {table_name}. Using default custom query.")
                df = pd.read_sql_query(custom_query, connection)
                print(f"  Successfully fetched {len(df)} rows from custom query.")
            except (oracledb.DatabaseError, pd.errors.DatabaseError) as e:
                print(f"  DATABASE ERROR processing {table_name}: {e}")

            return df

        else:
            try:
                print(f"  Executing query and fetching data...")
                df = pd.read_sql_query(query, connection)
                print(f"  Successfully fetched {len(df)} rows.")
                return df
            except (oracledb.DatabaseError, pd.errors.DatabaseError) as e:
                print(f"  DATABASE ERROR processing {table_name}: {e}")
        
    return None
