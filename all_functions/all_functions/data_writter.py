import pandas as pd
from typing import Dict, Any, Optional, List
from sqlalchemy import exc as sqlalchemy_exc, text
from sqlalchemy.engine import Engine

def write_dataframe_to_sql(df: pd.DataFrame, engine: Engine, table_config: Dict[str, Any]) -> None:
    """Writes a pandas DataFrame to a specified table in a SQL Server database.

    Args:
        df: The DataFrame to write to the database
        engine: The SQLAlchemy engine for the destination database
        table_config: A dictionary containing:
            - destination_schema: str, target schema name (default: 'dbo')
            - destination_table_name: str, target table name
            - write_method: str, one of ['replace', 'append'] (default: 'replace')

    Note:
        The function attempts a fast load first using the 'multi' method for MSSQL,
        falling back to a normal load if the fast load fails.
    """

    schema = table_config.get("destination_schema", "dbo") # Default to 'dbo'
    table_name = table_config.get("destination_table_name")
    write_method = table_config.get("write_method", "replace") # Default to 'replace'
    connection = engine.connect()

    print(f"  Attempting to write {len(df)} rows to destination: [{schema}].[{table_name}] (method: {write_method})...")
    try:
        try:
            # Method 1: Fast load if possible
            df.to_sql(
                name=table_name,
                con=connection,
                schema=schema,
                if_exists=write_method,
                index=False, # Do not write DataFrame index as a column
                chunksize=1000, # Write data in chunks for better performance with large tables
                method='multi' if engine.dialect.name == 'mssql' else None # Use 'multi' for better performance with mssql
            )
        except:
            # Method 2: Normal load
            print('Cannot perform fast load, perform normal load')
            df.to_sql(schema=schema,name=table_name, con=connection, if_exists=write_method, index=False)

        print(f"  Successfully wrote data to destination table [{schema}].[{table_name}].")
    except (pd.errors.DatabaseError, sqlalchemy_exc.SQLAlchemyError) as e:
        print(f"  ERROR: A database error occurred while writing to destination table [{schema}].[{table_name}]: {e}")
    except Exception as e:
        print(f"  ERROR: An unexpected error occurred while writing to destination table [{schema}].[{table_name}]: {e}")

def write_dataframe_to_stage_layer(df: pd.DataFrame, engine: Engine, table_config: Dict[str, Any]) -> None:
    """Writes a pandas DataFrame to a staging table in a SQL Server database.

    Args:
        df: The DataFrame to write to the staging area
        engine: The SQLAlchemy engine for the destination database
        table_config: A dictionary containing:
            - write_config: Dict containing:
                - dest_table_name: str, name of the destination table
                - dest_stage_schema: str, name of the staging schema

    Note:
        The function attempts a fast load first using the 'multi' method for MSSQL,
        falling back to a normal load if the fast load fails. Always uses 'replace'
        as the write method for staging tables.
    """

    write_config = table_config.get("write_config", {})
    dest_table_name = write_config.get("dest_table_name")
    dest_stage_schema = write_config.get("dest_stage_schema") # Default to 'dbo' if not specified
    connection = engine.connect()

    print(f"  Attempting to write {len(df)} rows to destination: [{dest_stage_schema}].[{dest_table_name}] (method: replace)...")
    try:
        try:
            # Method 1: Fast load if possible
            df.to_sql(
                schema=dest_stage_schema,
                name=dest_table_name,
                con=connection,
                if_exists='replace',
                index=False, # Do not write DataFrame index as a column
                chunksize=1000, # Write data in chunks for better performance with large tables
                method='multi' if engine.dialect.name == 'mssql' else None # Use 'multi' for better performance with mssql
            )
        except:
            # Method 2: Normal load
            print('Cannot perform fast load, perform normal load')
            df.to_sql(schema=dest_stage_schema,name=dest_table_name, con=connection, if_exists='replace', index=False)

        print(f"  Successfully wrote data to destination table [{dest_stage_schema}].[{dest_table_name}].")
    except (pd.errors.DatabaseError, sqlalchemy_exc.SQLAlchemyError) as e:
        print(f"  ERROR: A database error occurred while writing to destination table [{dest_stage_schema}].[{dest_table_name}]: {e}")
    except Exception as e:
        print(f"  ERROR: An unexpected error occurred while writing to destination table [{dest_stage_schema}].[{dest_table_name}]: {e}")

def process_data_from_stage_to_prod(table_config: Dict[str, Any], engine: Engine) -> None:
    """
    Process data from a staging table to a production table based on the provided configuration.

    Args:
        table_config: A dictionary containing:
            - write_config: Dict containing:
                - dest_stage_schema: str, source staging schema name
                - dest_prod_schema: str, target production schema name
                - dest_table_name: str, name of the table
        engine: The SQLAlchemy engine for the database connection

    Note:
        If the production table doesn't exist, it will be created using the structure
        of the staging table before the data is processed.
    """
    write_config = table_config.get("write_config", {})
    # Generate the data load query based on the table configuration
    stage_to_prod_sql_query = text(generate_data_load_query(write_config))

    # Execute a raw SQL statement (other than select statement)
    with engine.begin() as conn:
        # If production table does not exist, create it
        is_table_exists = check_table_exists(engine, write_config.get("dest_prod_schema"), write_config.get("dest_table_name"))
        if not is_table_exists:
            create_table_query = text(generate_prod_table_if_not_exists_query(
                write_config.get("dest_stage_schema"),
                write_config.get("dest_prod_schema"),
                write_config.get("dest_table_name")
            ))
            print(f"Creating production table if not exists: {create_table_query}")
            conn.execute(create_table_query)
        # Else, proceed with the data load operation
        conn.execute(stage_to_prod_sql_query)

def generate_data_load_query(table_config: Dict[str, Any]) -> str:
    """
    Generates a data load query based on the processing type defined in the table config.

    Args:
        table_config: A dictionary containing:
            - test_mode: bool, whether to run in test mode (default: True)
            - write_type: str, one of ['trunc_n_load', 'insert', 'upsert']
            - dest_stage_schema: str, source staging schema name
            - dest_prod_schema: str, target production schema name
            - dest_table_name: str, name of the table
            - unique_column: Optional[str], column name for upsert operations
            - col_list: List[str], list of columns for upsert operations
            - custom_load_query: Optional[str], custom SQL query if provided

    Returns:
        str: The generated SQL query for loading data from staging to production
    """
    test_mode = table_config.get("test_mode", True)  # Default to True if not set
    write_type = table_config.get("write_type")
    dest_stage_schema = table_config.get("dest_stage_schema")
    dest_prod_schema = table_config.get("dest_prod_schema")
    dest_table_name = table_config.get("dest_table_name")
    unique_columns = table_config.get("unique_columns", [])
    # For backward compatibility, also check for single unique_column
    if not unique_columns and table_config.get("unique_column"):
        unique_columns = [table_config.get("unique_column")]
    col_list = table_config.get("col_list", [])
    custom_query = table_config.get("custom_load_query", None)

    # Initialize query variable
    query = None
    
    if test_mode:
        print('Writing data on test mode')
        query = generate_trunc_n_load_query(dest_stage_schema, dest_prod_schema, dest_table_name)
    elif custom_query:
        print(f"Using provided custom query for {dest_table_name}.")
        query = custom_query
    elif write_type == "trunc_n_load":
        print('Writing data on truncate and load mode')
        query = generate_trunc_n_load_query(dest_stage_schema, dest_prod_schema, dest_table_name)
    elif write_type == "insert":
        print('Writing data on insert mode')
        query = generate_insert_query(dest_stage_schema, dest_prod_schema, dest_table_name)
    elif write_type == "upsert":
        print('Writing data on upsert mode')
        query = generate_upsert_query(dest_stage_schema, dest_prod_schema, dest_table_name, unique_columns, col_list)
    else:      
        # Default to a test query if conditions for other types aren't met
        print(f"Defaulting to truncate and load query for {dest_table_name}.")
        query = generate_trunc_n_load_query(dest_stage_schema, dest_prod_schema, dest_table_name)

    return query

def check_table_exists(engine: Engine, schema: str, table_name: str) -> bool:
    """
    Check if a table exists in the specified schema of the database.

    Args:
        engine: The SQLAlchemy engine for the database connection
        schema: The schema where the table should be located
        table_name: The name of the table to check

    Returns:
        bool: True if the table exists, False otherwise
    """
    print("Check if table exists in the database")

    query = f"""
    SELECT COUNT(*)
    FROM INFORMATION_SCHEMA.TABLES
    WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table_name}';
    """
    
    with engine.connect() as connection:
        result = connection.execute(text(query)).scalar()
    
    print(f"Table {schema}.{table_name} exists: {result > 0}")
    
    return result > 0

def generate_prod_table_if_not_exists_query(dest_stage_schema: str, dest_prod_schema: str, dest_table_name: str) -> str:
    """
    Generates a SQL query to create the production table if it does not exist.
    
    Args:
        dest_stage_schema: The schema name of the staging table
        dest_prod_schema: The schema name where the production table should be created
        dest_table_name: The name of the table to be created

    Returns:
        str: SQL query that will create the production table if it doesn't exist,
             using the structure of the staging table
    """
    
    create_table_query = f"""
    IF NOT EXISTS (SELECT * FROM INFORMATION_SCHEMA.TABLES 
                   WHERE TABLE_SCHEMA = '{dest_prod_schema}' 
                   AND TABLE_NAME = '{dest_table_name}')
    BEGIN
        SELECT *
        INTO {dest_prod_schema}.{dest_table_name}
        FROM {dest_stage_schema}.{dest_table_name};
    END;
    """
    
    return create_table_query

def generate_trunc_n_load_query(dest_stage_schema: str, dest_prod_schema: str, dest_table_name: str) -> str:
    """
    Generates a SQL query to perform a truncation and load operation.
    
    Args:
        dest_stage_schema: The schema name of the staging table (source)
        dest_prod_schema: The schema name of the production table (target)
        dest_table_name: The name of the table for both staging and production
    
    Returns:
        str: SQL query that will truncate the production table and load new data from staging
    """
    
    # Combine all parts to form the final truncation and load query
    trunc_n_load_query = f"""
    TRUNCATE TABLE {dest_prod_schema}.{dest_table_name};
    INSERT INTO {dest_prod_schema}.{dest_table_name}
    SELECT *
    FROM {dest_stage_schema}.{dest_table_name};
    """
    
    return trunc_n_load_query

def generate_insert_query(dest_stage_schema: str, dest_prod_schema: str, dest_table_name: str) -> str:
    """
    Generates a SQL query to perform an insert operation from staging to production.
    
    Args:
        dest_stage_schema: The schema name of the staging table (source)
        dest_prod_schema: The schema name of the production table (target)
        dest_table_name: The name of the table for both staging and production
    
    Returns:
        str: SQL query that will insert all records from staging table into production table
             without affecting existing records in the production table
    
    Note:
        This operation will only add new records and does not modify existing records
        in the production table. Use generate_upsert_query if you need to update
        existing records.
    """
    
    # Combine all parts to form the final insert query
    insert_query = f"""
    INSERT INTO {dest_prod_schema}.{dest_table_name}
    SELECT *
    FROM {dest_stage_schema}.{dest_table_name};
    """
    
    return insert_query

def generate_upsert_query(dest_stage_schema: str,dest_prod_schema: str,dest_table_name: str,unique_columns: List[str],col_list: List[str]) -> str:
    """
    Generates a SQL query to perform an upsert operation (merge) between staging and production tables.

    Args:
        dest_stage_schema: The schema name of the staging table (source)
        dest_prod_schema: The schema name of the production table (target)
        dest_table_name: The name of the table for both staging and production
        unique_columns: List of column names used for matching records between staging and production.
                       These columns form the composite key for matching records.
        col_list: List of column names to be included in the update/insert operation

    Returns:
        str: SQL MERGE statement that will update existing records and insert new ones
             based on the unique_columns match

    Note:
        - All column names will be converted to uppercase for consistency
        - The unique_columns will be excluded from the update SET clause
        - Uses SQL Server's MERGE syntax for atomic upsert operations
        - Multiple unique columns are combined with AND in the ON clause
    """
    # Convert all columns to upper case for consistency
    col_list = [col.upper() for col in col_list]
    unique_columns = [col.upper() for col in unique_columns]

    # Exclude the unique columns from the other columns list
    other_columns = [col for col in col_list if col not in unique_columns]
    
    # Create the ON clause for the merge statement with multiple columns
    on_conditions = [f"dest.[{col}] = src.[{col}]" for col in unique_columns]
    on_clause = " AND ".join(on_conditions)
    
    # Create the SET clause for the update statement
    set_clause = ", ".join([f"dest.[{col}] = src.[{col}]" for col in other_columns])
    
    # Create the INSERT clause for the insert statement
    insert_columns = ", ".join(f"[{col}]" for col in unique_columns + other_columns)
    insert_values = ", ".join([f"src.[{col}]" for col in unique_columns + other_columns])
    
    # Combine all parts to form the final upsert query
    upsert_query = f"""
    MERGE INTO {dest_prod_schema}.{dest_table_name} AS dest
    USING {dest_stage_schema}.{dest_table_name} AS src
    ON {on_clause}
    WHEN MATCHED THEN
        UPDATE SET {set_clause}
    WHEN NOT MATCHED THEN
        INSERT ({insert_columns})
        VALUES ({insert_values});
    """
    
    return upsert_query