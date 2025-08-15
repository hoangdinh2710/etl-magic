from all_functions.utils import SharePoint
from all_functions.config_loader import load_env_vars
import yaml
import base64
import pandas as pd
import os

def get_connection_details(connection_name):

    # Load environment variables from the global .env file
    project_env = load_env_vars('.env.global')

    # Create SharePoint client
    sp = SharePoint(
        SHAREPOINT_SITE = project_env.get('SHAREPOINT_SITE'),
        SHAREPOINT_SITE_NAME = project_env.get('SHAREPOINT_SITE_NAME'),
        SHAREPOINT_DOC = project_env.get('SHAREPOINT_DOC'),
        SHAREPOINT_APP_ID = project_env.get('SHAREPOINT_APP_ID'),
        SHAREPOINT_APP_SECRET = project_env.get('SHAREPOINT_APP_SECRET')
        )
    
    # Download file
    file_name= 'ENT_OPS_REPORTING_CREDENTIALS.xlsx'
    src_folder= 'Reporting Servers (Confidential)'
    dest_folder= 'credentials'

    sp.get_file(file_name,src_folder,dest_folder)
    # # Load credential
    # credential_df  = pd.read_excel(f'{dest_folder}\{file_name}',sheet_name='Database')

    # # Create the dictionary
    # connections_dict = {}
    # for index, row in credential_df.iterrows():
    #     connections_dict[row['Connection Name']] = {
    #         'server_name': row['Server Name'],
    #         'server_type': row['Server Type'],
    #         'server_account': row['Server Account'],
    #         'password': row['Password']
    #     }
    
    # # Delete file

    # file_path = f'{dest_folder}\{file_name}'
    # if os.path.exists(file_path):
    #     os.remove(file_path)
    #     print(f"Deleted file: {file_path}")
    # else:
    #     print(f"File not found: {file_path}")

    # return connections_dict[connection_name]

if __name__ == "__main__":
    connection_name = 'CDW_01P'  # Replace with your connection name
    connection_info = get_connection_details(connection_name)
    print(connection_info)  # Output the connection details for verification