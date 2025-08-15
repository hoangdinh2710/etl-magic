# database.py
import oracledb
from sqlalchemy import create_engine
import urllib.parse
from sqlalchemy.exc import SQLAlchemyError

def create_database_engine(configs):
    """
    Factory function to create a SQLAlchemy engine based on the database type.
    
    Args:        
    configs (dict): Configuration dictionary containing database connection parameters.

    Returns:
        A SQLAlchemy Engine object, or None if connection fails.
    """
    database_type = configs.get("database_type").lower()
    
    if not database_type:
        print("ERROR: Database type not specified in configurations.")
        return None
    if database_type == 'oracle':
        return create_oracle_engine(configs)
    elif database_type == 'mssql':
        return create_mssql_engine(configs)
    else:
        print(f"Unsupported database type: {database_type}")
        return None

def create_oracle_engine(configs):
    """
    Creates a SQLAlchemy engine for Oracle with Thin/Thick mode fallback logic.
    
    Args:
        user (str): Oracle database username.
        password (str): Oracle database password.
        dsn (str): Oracle database DSN (e.g., 'host:port/service_name').
        oracle_client_lib_path (str): Path to the Oracle Instant Client library for Thick mode.

    Returns:
        A SQLAlchemy Engine object, or None if connection fails.
    """
    try:
        print("Loading Oracle configurations...")
        # Load configurations from the provided dictionary

        oracle_user = configs.get("oracle_user", "")
        oracle_password = configs.get("oracle_password", "")
        oracle_dsn = configs.get("oracle_dsn", "")
        oracle_client_lib_path = configs.get("oracle_client_lib_dir", "")
        print(oracle_client_lib_path)
    except KeyError as e:
        print(f"ERROR: Missing required configuration for Oracle: {e}")
        return None

    def connection_creator():
        """Function passed to SQLAlchemy to handle connection logic."""
        # Attempt 1: Thin Mode (no client library needed)
        try:
            print("Attempting Oracle connection in Thin mode...")
            conn = oracledb.connect(user=oracle_user, password=oracle_password, dsn=oracle_dsn)
            print("Successfully established a connection via Thin mode.")
            return conn
        except oracledb.DatabaseError as e_thin:
            print(f"Thin mode connection failed: {e_thin}")
            print("Attempting to fall back to Thick mode...")
            
            # Attempt 2: Thick Mode (requires Oracle Instant Client)
            try:
                if oracle_client_lib_path:
                    print(f"Initializing Oracle Client for Thick mode from: {oracle_client_lib_path}")
                    oracledb.init_oracle_client(lib_dir=oracle_client_lib_path)
                else:
                    print("WARNING: Thick mode attempted but 'thick_mode_lib_dir' is not set in global_config.yaml.")
                    print("Initializing Oracle Client from system path (this may fail).")
                    oracledb.init_oracle_client()
                
                conn = oracledb.connect(user=oracle_user, password=oracle_password, dsn=oracle_dsn)
                print("Successfully established a connection via Thick mode.")
                return conn
            except Exception as e_thick:
                print(f"CRITICAL: Thick mode fallback also failed: {e_thick}")
                # Re-raise the exception to signal failure to create_engine
                raise

    try:
        engine = create_engine(
            f"oracle+oracledb://{oracle_user}@{oracle_dsn}",
            creator=connection_creator,
            pool_pre_ping=True  # Checks connection health before use
        )
        # Test the connection to confirm the creator logic works
        with engine.connect() as connection:
            print("SQLAlchemy engine created and test connection successful.")
        return engine
    except Exception as e:
        print(f"FATAL: Failed to create SQLAlchemy engine: {e}")
        return None
    
def create_mssql_engine(configs):
    """
    Creates a SQLAlchemy engine for SQL Server.
    
    Args:
        driver (str): ODBC driver name.
        server (str): SQL Server hostname or IP address.
        database (str): SQL Server database name.
        user (str): SQL Server username.
        password (str): SQL Server password.

    Returns:
        A SQLAlchemy Engine object, or None if connection fails.
    """
    # Load configurations
    try:
        print("Loading SQL Server configurations...")
        driver = configs.get("mssql_driver", "ODBC Driver 17 for SQL Server")
        server_name = configs.get("mssql_server_name", "")
        db_name = configs.get("mssql_database_name", "")
        user = configs.get("mssql_user", "")
        password = configs.get("mssql_password", "")
    except KeyError as e:
        print(f"ERROR: Missing required configuration for SQL Server: {e}")
        return None

    # URL-encode the driver name to handle spaces
    driver_encoded = urllib.parse.quote_plus(driver)
    
    if user and password:
        # For SQL Server Authentication
        user_encoded = urllib.parse.quote_plus(user)
        password_encoded = urllib.parse.quote_plus(password)
        conn_url = f"mssql+pyodbc://{user_encoded}:{password_encoded}@{server_name}/{db_name}?driver={driver_encoded}"
    else:
        # For Windows Authentication
        conn_url = f"mssql+pyodbc://{server_name}/{db_name}?driver={driver_encoded}&trusted_connection=yes"
        
    try:
        print(f"Creating SQLAlchemy engine for server: {server_name}...")
        engine = create_engine(conn_url)
        # Test the connection to fail early if config is wrong
        with engine.connect() as connection:
            print("SQLAlchemy engine created and test connection successful.")
        return engine
    except SQLAlchemyError as e:
        print(f"Error creating SQLAlchemy engine: {e}")
        return None
    