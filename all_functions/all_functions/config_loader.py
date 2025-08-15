# config_loader.py
import os
import yaml
from dotenv import load_dotenv

def load_yaml_config(config_path):
    """Loads a single YAML configuration file with robust error handling."""
    try:
        with open(config_path, 'r') as f:
            config = yaml.safe_load(f)
        print(f"Configuration successfully loaded from '{config_path}'.")
        return config
    except FileNotFoundError:
        print(f"ERROR: Configuration file '{config_path}' not found.")
        return None
    except yaml.YAMLError as e:
        print(f"ERROR: Could not decode YAML from '{config_path}'. Check syntax: {e}")
        return None
    except Exception as e:
        print(f"ERROR: An unexpected error occurred loading '{config_path}': {e}")
        return None

def load_env_vars(env_path):
    """Loads environment variables from a single .env file into a dictionary without modifying os.environ."""
    if not os.path.exists(env_path):
        print(f"WARNING: Environment file not found at '{env_path}'. Skipping.")
        return {}

    print(f"Loading environment variables from: {env_path}")
    env_vars = {}
    with open(env_path, 'r') as file:
        for line in file:
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            if '=' in line:
                key, value = line.split('=', 1)
                env_vars[key.strip()] = value.strip().strip('"').strip("'")
    return env_vars

def load_all_configs(local_config_path,env_path):
    """
    Loads all necessary configurations and returns a single dictionary.
    """
    # Define global path
    global_config_path='global_config.yaml' 
    global_env_path='.env.global'
    
    # Load YAML configs
    local_config = load_yaml_config(local_config_path)
    if not local_config: return None
    
    global_config = load_yaml_config(global_config_path)
    if not global_config: return None

    # Load environment variables
    local_envs = load_env_vars(env_path)
    global_envs = load_env_vars(global_env_path)

    # Consolidate into a single config dictionary
    configs = {

        # --- SOURCE Oracle connection details ---
        "source_oracle_user": local_envs.get("SOURCE_ORACLE_DB_USER",""),
        "source_oracle_password": local_envs.get("SOURCE_ORACLE_DB_PASSWORD",""),
        "source_oracle_dsn": local_envs.get("SOURCE_ORACLE_DB_DSN",""),

        # --- SOURCE SQL Server Connection Details ---
        "source_mssql_server_name": local_envs.get("SOURCE_MSSQL_SERVER_NAME"),
        "source_mssql_database_name": local_envs.get("SOURCE_MSSQL_DATABASE_NAME"),
        "source_mssql_user": local_envs.get("SOURCE_MSSQL_USER"),
        "source_mssql_password": local_envs.get("SOURCE_MSSQL_PASSWORD"),
        "source_mssql_trusted_connection": local_envs.get("SOURCE_MSSQL_TRUSTED_CONNECTION"),

        # --- SOURCE Azure AD App connection details ---
        "tenant_id": global_envs.get("TENANT_ID"),
        "client_id": global_envs.get("CLIENT_ID"),
        "client_secret": global_envs.get("CLIENT_SECRET"),

        # --- SOURCE API Connection Details ---

        # --- DESTINATION SQL Server Connection Details ---
        "dest_mssql_server_name": local_envs.get("DEST_MSSQL_SERVER_NAME") or global_envs.get("DEST_MSSQL_SERVER_NAME") , # try to use local env first, then global
        "dest_mssql_database_name": local_envs.get("DEST_MSSQL_DATABASE_NAME") or global_envs.get("DEST_MSSQL_DATABASE_NAME") , # try to use local env first, then global
        "dest_mssql_user": local_envs.get("DEST_MSSQL_USER") or global_envs.get("DEST_MSSQL_USER") , # try to use local env first, then global
        "dest_mssql_password": local_envs.get("DEST_MSSQL_PASSWORD") or global_envs.get("DEST_MSSQL_PASSWORD") , # try to use local env first, then global
        "dest_mssql_trusted_connection": local_envs.get("DEST_MSSQL_TRUSTED_CONNECTION") or global_envs.get("DEST_MSSQL_TRUSTED_CONNECTION", "no"), # try to use local env first, then global, default to 'no'

        # --- DESTINATION SQL Server Connection Details ---
        "logging_mssql_server_name": local_envs.get("LOGGING_MSSQL_SERVER_NAME") or global_envs.get("LOGGING_MSSQL_SERVER_NAME") , # try to use local env first, then global
        "logging_mssql_database_name": local_envs.get("LOGGING_MSSQL_DATABASE_NAME") or global_envs.get("LOGGING_MSSQL_DATABASE_NAME") , # try to use local env first, then global
        "logging_mssql_user": local_envs.get("LOGGING_MSSQL_USER") or global_envs.get("LOGGING_MSSQL_USER") , # try to use local env first, then global
        "logging_mssql_password": local_envs.get("LOGGING_MSSQL_PASSWORD") or global_envs.get("LOGGING_MSSQL_PASSWORD") , # try to use local env first, then global
        "logging_mssql_trusted_connection": local_envs.get("LOGGING_MSSQL_TRUSTED_CONNECTION") or global_envs.get("LOGGING_MSSQL_TRUSTED_CONNECTION", "no"), # try to use local env first, then global, default to 'no'

        # Oracle Settings from global_config.yaml
        "oracle_client_lib_dir": global_config.get("oracle_settings", {}).get("thick_mode_lib_dir"),

        # MSSQL Settings from global_config.yaml
        "mssql_driver":  global_config.get("mssql_settings").get("mssql_driver"), 

        # SharePoint Settings from global_config.yaml
        "sp_site": local_config.get("sp_site") or global_config.get("sharepoint_settings").get("global_sp_site"), # try to use local env first, then global
        "sp_drive": local_config.get("sp_drive") or global_config.get("sharepoint_settings").get("global_sp_drive"), # try to use local env first, then global

        # Processing settings from config.yaml and global_config.yaml
        "project_settings": local_config.get("project_settings", {}),
        "test_mode": local_config.get("project_settings", {}).get("test_mode", False),
        "job_name": local_config.get("project_settings", {}).get("job_name", ""),
        "job_description": local_config.get("project_settings", {}).get("job_description", ""),
        "tables_to_process": local_config.get("project_settings", {}).get("tables_to_process", []),
        "source_type": local_config.get("project_settings", {}).get("source_type"),
        "project_dest_stage_schema": local_config.get("project_settings", {}).get("project_dest_stage_schema") or global_config.get("mssql_settings").get("global_dest_stage_schema"), # Default to global if not set in local_config
        "project_dest_prod_schema": local_config.get("project_settings", {}).get("project_dest_prod_schema") or global_config.get("mssql_settings").get("global_dest_prod_schema"), # Default to global if not set in local_config
    }
    # Define source and destination configurations
    source_config = {
        "database_type": configs["source_type"],
        "oracle_user": configs["source_oracle_user"],
        "oracle_password": configs["source_oracle_password"],
        "oracle_dsn": configs["source_oracle_dsn"],
        "oracle_client_lib_dir": configs["oracle_client_lib_dir"],
        "mssql_driver": configs["mssql_driver"],
        "mssql_server_name": configs["source_mssql_server_name"],
        "mssql_database_name": configs["source_mssql_database_name"],
        "mssql_user": configs["source_mssql_user"],
        "mssql_password": configs["source_mssql_password"],
        "mssql_trusted_connection": configs["source_mssql_trusted_connection"]
    }

    dest_config = {
        "database_type": 'mssql',
        "mssql_driver": configs["mssql_driver"],
        "mssql_server_name": configs["dest_mssql_server_name"],
        "mssql_database_name": configs["dest_mssql_database_name"],
        "mssql_user": configs["dest_mssql_user"],
        "mssql_password": configs["dest_mssql_password"],
        "mssql_trusted_connection": configs["dest_mssql_trusted_connection"]
    }

    logging_config = {
        "database_type": 'mssql',
        "mssql_driver": configs["mssql_driver"],
        "mssql_server_name": configs["logging_mssql_server_name"],
        "mssql_database_name": configs["logging_mssql_database_name"],
        "mssql_user": configs["logging_mssql_user"],
        "mssql_password": configs["logging_mssql_password"],
        "mssql_trusted_connection": configs["logging_mssql_trusted_connection"],
        "mssql_table_name": local_config.get("project_settings", {}).get("project_logging_table_name") or global_config.get("mssql_settings").get("global_logging_table_name"), # Default to global if not set in local_config
        "mssql_schema_name": local_config.get("project_settings", {}).get("project_logging_schema_name") or global_config.get("mssql_settings").get("global_logging_schema_name"), # Default to global if not set in local_config
    }

    # Add source and destination configurations to the main configs dictionary
    configs["source_config"]  = source_config
    configs["dest_config"]  = dest_config
    configs["logging_config"]  = logging_config

    # Validation check for critical paths
    if configs["source_type"] == 'oracle' and( not configs["source_oracle_user"] or not configs["source_oracle_password"] or not configs["source_oracle_dsn"]):
        print("CRITICAL ERROR: Oracle credentials not set in environment files.")
        return None
    
    if configs["source_type"] == 'mssql':
        if not configs["source_mssql_server_name"] or not configs["source_mssql_database_name"]:
            print("CRITICAL ERROR: SQL Server source info is not set in environment files.")
    
            if configs["source_mssql_trusted_connection"] != "yes":
                if not configs["source_mssql_user"]:
                    print("CRITICAL ERROR: Source SQL Server user is missing but trusted connection is not set to 'yes'.")
                    return None
        if not configs["dest_mssql_server_name"] or not configs["dest_mssql_database_name"]:
            print("CRITICAL ERROR: SQL Server destination info is not set in environment files.")

            if configs["dest_mssql_trusted_connection"] != "yes":
                if not configs["dest_mssql_user"]:
                    print("CRITICAL ERROR: Destination SQL Server user is missing but trusted connection is not set to 'yes'.")
                    return None

    return configs
