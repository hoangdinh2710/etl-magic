# utils.py
import pandas as pd
import requests
import re

def generate_dynamic_range(start_num, end_num, gap):
    """
    Generates a list of numbers for batch processing periods.
    The list goes from a smaller number (more recent, e.g., 0 days ago) 
    to a larger number (less recent, e.g., 365 days ago).
    
    Example: (0, 90, 30) -> [0, 30, 60, 90]
    """
    if start_num > end_num:
        print(f"Warning in generate_dynamic_range: start_num ({start_num}) is greater than end_num ({end_num}). Swapping them.")
        start_num, end_num = end_num, start_num

    result = list(range(start_num, end_num, gap))
    
    # Ensure the final end number is included in the list
    if end_num not in result:
        result.append(end_num)
        
    return sorted(result)

def get_date_string_today():
    """
    Returns the current date as a tuple of strings in the format (YYYY, MM, DD).
    """
    from datetime import datetime
    today_date = datetime.today()
    year_str = f"{today_date.year:04d}"
    month_str = f"{today_date.month:02d}"
    day_str = f"{today_date.day:02d}"
    return year_str,month_str,day_str

# SharePoint Class
from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.user_credential import UserCredential
from office365.sharepoint.files.file import File
from datetime import datetime
from office365.runtime.auth.authentication_context import AuthenticationContext

class SharePoint():

    def __init__(self, SHAREPOINT_SITE, SHAREPOINT_SITE_NAME, SHAREPOINT_DOC, USERNAME=None, PASSWORD=None, SHAREPOINT_APP_ID=None, SHAREPOINT_APP_SECRET=None):
        self.SHAREPOINT_SITE = SHAREPOINT_SITE
        self.SHAREPOINT_SITE_NAME = SHAREPOINT_SITE_NAME
        self.SHAREPOINT_DOC = SHAREPOINT_DOC
        self.USERNAME = USERNAME
        self.PASSWORD = PASSWORD
        self.SHAREPOINT_APP_ID = SHAREPOINT_APP_ID
        self.SHAREPOINT_APP_SECRET = SHAREPOINT_APP_SECRET

    def _auth(self):
        # Authenticate using app id and secret
        auth_ctx = AuthenticationContext(self.SHAREPOINT_SITE)
        auth_ctx.acquire_token_for_app(client_id=self.SHAREPOINT_APP_ID, client_secret=self.SHAREPOINT_APP_SECRET)
        conn = ClientContext(self.SHAREPOINT_SITE, auth_ctx)
        print(auth_ctx)
        return conn
    
        # # Authenticate using user email and password
        # conn = ClientContext(self.SHAREPOINT_SITE).with_credentials(
        #     UserCredential(
        #         self.USERNAME,
        #         self.PASSWORD
        #     )
        # )
        # return conn


    def get_files_list(self, folder_name):
        conn = self._auth()
        target_folder_url = f"{self.SHAREPOINT_DOC}/{folder_name}"
        root_folder = conn.web.get_folder_by_server_relative_url(target_folder_url)
        root_folder.expand(["Files", "Folders"]).get().execute_query()
        return root_folder.files
    
    def get_folder_list(self, folder_name):
        conn = self._auth()
        target_folder_url = f"{self.SHAREPOINT_DOC}/{folder_name}"
        root_folder = conn.web.get_folder_by_server_relative_url(target_folder_url)
        root_folder.expand(["Folders"]).get().execute_query()
        return root_folder.folders

    def download_file(self, file_name, folder_name):
        conn = self._auth()
        file_url = f'/sites/{self.SHAREPOINT_SITE_NAME}/{self.SHAREPOINT_DOC}/{folder_name}/{file_name}'
        file = File.open_binary(conn, file_url)
        
        return file.content
    
    def download_latest_file(self, folder_name):
        date_format = "%Y-%m-%dT%H:%M:%SZ"
        files_list = self.get_files_list(folder_name)
        file_dict = {}
        for file in files_list:
            dt_obj = datetime.datetime.strptime(file.time_last_modified, date_format)
            file_dict[file.name] = dt_obj
        # sort dict object to get the latest file
        file_dict_sorted = {key:value for key, value in sorted(file_dict.items(), key=lambda item:item[1], reverse=True)}    
        latest_file_name = next(iter(file_dict_sorted))
        content = self.download_file(latest_file_name, folder_name)
        return latest_file_name, content
        
    def upload_file(self, file_name, folder_name, content):
        conn = self._auth()
        target_folder_url = f'/sites/{self.SHAREPOINT_SITE_NAME}/{self.SHAREPOINT_DOC}/{folder_name}'
        target_folder = conn.web.get_folder_by_server_relative_path(target_folder_url)
        response = target_folder.upload_file(file_name, content).execute_query()
        return response
    
    def upload_file_in_chunks(self, file_path, folder_name, chunk_size, chunk_uploaded=None, **kwargs):
        conn = self._auth()
        target_folder_url = f'/sites/{self.SHAREPOINT_SITE_NAME}/{self.SHAREPOINT_DOC}/{folder_name}'
        target_folder = conn.web.get_folder_by_server_relative_path(target_folder_url)
        response = target_folder.files.create_upload_session(
            source_path=file_path,
            chunk_size=chunk_size,
            chunk_uploaded=chunk_uploaded,
            **kwargs
        ).execute_query()
        return response
    
    def get_list(self, list_name):
        conn = self._auth()
        target_list = conn.web.lists.get_by_title(list_name)
        items = target_list.items.get().execute_query()

        return items
        
    def get_file_properties_from_folder(self, folder_name):
        files_list = self.get_files_list(folder_name)
        properties_list = []
        for file in files_list:
            file_dict = {
                'file_id': file.unique_id,
                'file_name': file.name,
                'major_version': file.major_version,
                'minor_version': file.minor_version,
                'file_size': file.length,
                'time_created': file.time_created,
                'time_last_modified': file.time_last_modified
            }
            properties_list.append(file_dict)
            file_dict = {}
        return properties_list

    def save_file(self, file_n, file_obj, dest_folder):
        file_dir_path = f'{dest_folder}/{file_n}'
        with open(file_dir_path, 'wb') as f:
            f.write(file_obj)

    def get_file(self,file_n, src_folder, dest_folder):
        file_obj = self.download_file(file_n, src_folder)
        self.save_file(file_n, file_obj, dest_folder)

    def get_files(self,src_folder,dest_folder):
        files_list = self.get_files_list(src_folder)
        for file in files_list:
            self.get_file(file.name, src_folder, dest_folder)

    def get_files_by_pattern(self,keyword, src_folder, dest_folder):
        files_list = self.get_files_list(src_folder)
        for file in files_list:
            if re.search(keyword, file.name):
                self.get_file(file.name, src_folder, dest_folder)

    def get_files_by_create_date(self,created_date, src_folder, dest_folder):
        files_list = self.get_file_list(src_folder)
        for file in files_list:
            if datetime.strptime(file.time_created, '%Y-%m-%dT%H:%M:%SZ') >= created_date:
                self.get_file(file.name, src_folder, dest_folder)

    def get_files_by_modify_date(self,last_modified_date, src_folder, dest_folder):
        files_list = self.get_file_list(src_folder)
        for file in files_list:
            if datetime.strptime(file.time_last_modified, '%Y-%m-%dT%H:%M:%SZ') >= last_modified_date:
                self.get_file(file.name, src_folder, dest_folder)

