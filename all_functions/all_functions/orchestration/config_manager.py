"""
Configuration Manager for ETL Orchestration

Handles loading and managing configurations from multiple sources including
global configs, project configs, and environment variables.
"""

import os
import yaml
from pathlib import Path
from typing import Dict, Any, Optional, List
from pydantic import BaseModel, validator
from ..config_loader import load_all_configs


class DatabaseConfig(BaseModel):
    """Database connection configuration"""
    database_type: str
    server_name: Optional[str] = None
    database_name: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    trusted_connection: Optional[str] = "no"
    driver: Optional[str] = None
    dsn: Optional[str] = None
    oracle_client_lib_dir: Optional[str] = None


class TableConfig(BaseModel):
    """Configuration for individual table processing"""
    table_name: str
    read_config: Dict[str, Any]
    write_config: Dict[str, Any]
    transform_config: Optional[Dict[str, Any]] = {}
    validation_config: Optional[Dict[str, Any]] = {}


class ProjectConfig(BaseModel):
    """Project-level configuration"""
    job_name: str
    job_description: Optional[str] = ""
    source_type: str
    test_mode: bool = False
    project_dest_stage_schema: Optional[str] = None
    project_dest_prod_schema: Optional[str] = None
    tables_to_process: List[Dict[str, Any]] = []
    
    # Prefect-specific settings
    flow_name: Optional[str] = None
    retry_count: int = 1
    retry_delay_seconds: int = 60
    task_runner: str = "sequential"  # sequential, concurrent, or dask
    
    # Great Expectations settings
    enable_data_validation: bool = True
    validation_suite_name: Optional[str] = None
    data_docs_enabled: bool = True


class ConfigManager:
    """
    Enhanced configuration manager that builds upon existing config_loader
    and adds Prefect and Great Expectations specific configurations.
    """
    
    def __init__(self, project_path: str):
        self.project_path = Path(project_path).resolve()
        self.project_name = self.project_path.name
        self.configs = None
        self._load_configurations()
    
    def _load_configurations(self) -> None:
        """Load all configurations using the existing config loader"""
        config_path = self.project_path / "config.yaml"
        env_path = self.project_path / ".env"
        
        # Use existing config loader as base
        self.configs = load_all_configs(
            local_config_path=str(config_path),
            env_path=str(env_path)
        )
        
        if not self.configs:
            raise ValueError(f"Failed to load configurations from {self.project_path}")
        
        # Add orchestration-specific enhancements
        self._enhance_configurations()
    
    def _enhance_configurations(self) -> None:
        """Add orchestration-specific configuration enhancements"""
        # Add project metadata
        self.configs['project_name'] = self.project_name
        self.configs['project_path'] = str(self.project_path)
        
        # Add default orchestration settings if not present
        project_settings = self.configs.get('project_settings', {})
        
        # Prefect settings
        self.configs['orchestration'] = {
            'flow_name': project_settings.get('flow_name', f"{self.project_name}_flow"),
            'retry_count': project_settings.get('retry_count', 1),
            'retry_delay_seconds': project_settings.get('retry_delay_seconds', 60),
            'task_runner': project_settings.get('task_runner', 'sequential'),
            'enable_data_validation': project_settings.get('enable_data_validation', True),
            'validation_suite_name': project_settings.get('validation_suite_name'),
            'data_docs_enabled': project_settings.get('data_docs_enabled', True)
        }
        
        # Intermediate storage settings
        self.configs['storage'] = {
            'intermediate_format': project_settings.get('intermediate_format', 'parquet'),
            'intermediate_path': project_settings.get('intermediate_path', f"data/intermediate/{self.project_name}"),
            'cleanup_intermediate': project_settings.get('cleanup_intermediate', True),
            'compression': project_settings.get('compression', 'snappy')
        }
    
    def get_database_config(self, config_type: str) -> DatabaseConfig:
        """Get database configuration by type (source, dest, logging)"""
        config_key = f"{config_type}_config"
        if config_key not in self.configs:
            raise ValueError(f"Database configuration '{config_type}' not found")
        
        db_config = self.configs[config_key]
        return DatabaseConfig(**db_config)
    
    def get_project_config(self) -> ProjectConfig:
        """Get project configuration as Pydantic model"""
        project_settings = self.configs.get('project_settings', {})
        orchestration = self.configs.get('orchestration', {})
        
        return ProjectConfig(
            job_name=self.configs.get('job_name', self.project_name),
            job_description=self.configs.get('job_description', ''),
            source_type=self.configs.get('source_type'),
            test_mode=self.configs.get('test_mode', False),
            project_dest_stage_schema=self.configs.get('project_dest_stage_schema'),
            project_dest_prod_schema=self.configs.get('project_dest_prod_schema'),
            tables_to_process=self.configs.get('tables_to_process', []),
            flow_name=orchestration.get('flow_name'),
            retry_count=orchestration.get('retry_count', 1),
            retry_delay_seconds=orchestration.get('retry_delay_seconds', 60),
            task_runner=orchestration.get('task_runner', 'sequential'),
            enable_data_validation=orchestration.get('enable_data_validation', True),
            validation_suite_name=orchestration.get('validation_suite_name'),
            data_docs_enabled=orchestration.get('data_docs_enabled', True)
        )
    
    def get_table_configs(self) -> List[TableConfig]:
        """Get all table configurations as Pydantic models"""
        tables = self.configs.get('tables_to_process', [])
        return [TableConfig(**table) for table in tables]
    
    def get_storage_config(self) -> Dict[str, Any]:
        """Get intermediate storage configuration"""
        return self.configs.get('storage', {})
    
    def get_full_config(self) -> Dict[str, Any]:
        """Get the complete configuration dictionary"""
        return self.configs
    
    def update_config(self, key: str, value: Any) -> None:
        """Update a configuration value"""
        self.configs[key] = value
    
    def save_config_updates(self) -> None:
        """Save configuration updates back to the project config file"""
        config_path = self.project_path / "config.yaml"
        
        # Extract only the local project settings to save
        local_config = {
            'project_settings': self.configs.get('project_settings', {}),
            'sp_site': self.configs.get('sp_site'),
            'sp_drive': self.configs.get('sp_drive')
        }
        
        with open(config_path, 'w') as f:
            yaml.safe_dump(local_config, f, default_flow_style=False, indent=2)
