# main.py
import sys
from .data_writter import write_dataframe_to_stage_layer, process_data_from_stage_to_prod
from .database_connector import create_database_engine
from .data_reader import process_and_extract_data
import pandas as pd
import os
import logging
import time

def extract_and_load(configs):

    """
    Function to extract data from a source database and load it into a destination database.
    """
    logging.info(configs)

    # --- 1.1 Create Database Engine for source---
    source_config = configs.get('source_config', {})
    source_engine = create_database_engine(source_config)

    if not source_engine:
        print("CRITICAL: Could not create database engine for source. Exiting.")
        logging.error("CRITICAL: Could not create database engine for source. Exiting.")
        sys.exit(1)

    # --- 1.2 Create Database Engine for destination ---
    dest_config = configs.get('dest_config', {})
    dest_engine = create_database_engine(dest_config)

    if not source_engine:
        print("CRITICAL: Could not create database engine for destination. Exiting.")
        logging.error("CRITICAL: Could not create database engine for destination. Exiting.")
        sys.exit(1)

    # Validate configurations
    if not all([dest_engine, source_engine]):
        print("CRITICAL ERROR: Source and Destination SQL Server connection details are incomplete. Please check your .env file.")
        logging.error("CRITICAL ERROR: Source and Destination SQL Server connection details are incomplete. Please check your .env file.")
        sys.exit(1)

    # Get project settings from YAML config
    tables_config_list = configs.get("tables_to_process", [])
    if not tables_config_list:
        print("CRITICAL ERROR: No tables to process found in the configuration. Exiting.")
        logging.error("CRITICAL ERROR: No tables to process found in the configuration. Exiting.")
        sys.exit(1)

    # Define variables to track progress
    total_tables = len(tables_config_list)
    success_count = 0
    failure_count = 0
    failed_tables = []

    for table_config in tables_config_list:
        try:
            
            start_time = time.time()  # Start timing

            # Load test mode
            table_config['test_mode'] = configs.get('test_mode',True) # Default to True if not set
  
            # Load stage and prod schema from table_config or use project defaults    
            if not table_config.get('write_config').get("project_dest_stage_schema" or table_config.get('write_config').get("project_dest_prod_schema")):
                print(f"WARNING: Stage or Prod schema not defined for table '{table_config.get('table_name')}'. Using project level defaults.")
                # If stage and prod schemas are not defined, use project level defaults:
                table_config['write_config']['dest_stage_schema'] = configs.get('project_dest_stage_schema')
                table_config['write_config']['dest_prod_schema'] = configs.get('project_dest_prod_schema')

            print(table_config)
            if not table_config:
                print(f"WARNING: Skipping table config due to missing configurations for': {table_config}")
                continue
        
            # 1. Read data from source into a DataFrame
            df = process_and_extract_data(source_engine, table_config)

            table_config['write_config']['col_list'] = df.columns.tolist() if df is not None else []

            # 2. If DataFrame is successfully created, write it to the staging layer
            dest_table_name = table_config.get('write_config').get("dest_table_name")
            if df is not None:
                write_dataframe_to_stage_layer(df, dest_engine, table_config)
            else:
                print(f"  Skipping write for '{table_config.get('write_config').get("dest_table_name")}' as no data was read from source.")

            # 3. If the table is configured to move from staging to production, execute the move        
            print(f"  Moving data from staging to production for table: {dest_table_name}")
            process_data_from_stage_to_prod(table_config, dest_engine)
                
            success_count += 1
            print("  Successfully processed table: ", dest_table_name)

            
            # End timing and print duration
            end_time = time.time()
            duration = end_time - start_time
            print(f"Time taken to process table '{dest_table_name}': {duration:.2f} seconds")

        except Exception as e:
            print(f"  ERROR: Failed to process table '{table_config.get('write_config').get('dest_table_name')}': {e}")
            logging.error(f"  ERROR: Failed to process table '{table_config.get('write_config').get('dest_table_name')}': {e}")
            failure_count += 1
            failed_tables.append({"read_config": table_config.get('read_config'), "write_config": table_config.get('write_config'), "error_code": str(e)})
            continue

    # --- Print summary of the process ---
    print(f"Total tables processed: {total_tables}")
    print(f"Successfully processed: {success_count}")
    print(f"Failed to process: {failure_count}")

    # --- Save failed tables to CSV if any ---

    if failed_tables:
        # Define project folder
        project_folder = configs['project_folder']
        # Create folder if not exist
        if not os.path.exists(f"logs/{project_folder}/"):
            os.makedirs(f"logs/{project_folder}/", exist_ok=True)
        # Save failed tables to CSV
        failed_tables_df = pd.DataFrame(failed_tables)
        failed_tables_df.to_csv(f"logs/{project_folder}/failed_tables.csv", index=False)

    print("\nDisposing SQLAlchemy engine resources.")
    if source_engine:
        source_engine.dispose()
    if dest_engine:
        dest_engine.dispose()

    print("\n--- Script Finished ---")
