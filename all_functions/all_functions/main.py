# main.py
import sys
import os
from .config_loader import load_all_configs
from .generate_log import run_with_logging, log_job_event_to_mssql_old_method
from .data_processor import extract_and_load
import logging
from pathlib import Path

def run_all(folder_path,test_mode=None):

    """
    Main orchestration function to run the ETL process.
    """

    print("--- Starting On Premise data to Parquet ETL Script ---")
    
    folder_path = Path(folder_path).resolve()

    # --- 1. Load All Configurations ---
    configs = load_all_configs(
        local_config_path=f"{folder_path}/config.yaml",
        env_path=f"{folder_path}/.env"
    )
    if not configs:
        print("CRITICAL: Failed to load configurations. Exiting.")
        sys.exit(1)

    # Define parent directory of the project folder
    # Get parent directory of the project folder
    parent_dir = folder_path.parent
    
    # Add project folder path to configs
    project_name = folder_path.name
    #project_name = folder_path.split('projects/')[-1]
    configs['project_folder'] = project_name
    print(f"Execute script from project folder: {parent_dir}")
        
    print(configs)

    # --- 2. Set Logging Configurations ---
    log_folder_path = f'logs/{parent_dir}/{project_name}'
    # Check if the folder exists
    if not os.path.exists(log_folder_path):
        os.makedirs(log_folder_path)
    # Remove existing log files if they exist
    for filename in os.listdir(log_folder_path):
        file_path = os.path.join(log_folder_path, filename)
        if os.path.isfile(file_path):
            os.remove(file_path)
    # Configure logging info
    logging.basicConfig(filename=f'{log_folder_path}/output.log', level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

    # Add test mode to config if provided
    if test_mode:
        configs['test_mode'] = test_mode

    # --- 3. Run data processing with logging ---

    # Run with logging
    job_id = f'local_py_{configs.get('job_name', '')}'
    job_name = configs.get('job_name','')

    run_with_logging(
        configs=configs,
        job_id=job_id,
        job_name=job_name,
        job_fn=lambda: extract_and_load(configs),
        user='local_machine',
        workspace_id='local_machine'
        )
    # Close loggging:
    logging.shutdown()



