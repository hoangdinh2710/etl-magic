"""
Legacy Configuration Adapter

This module provides compatibility between your existing configuration format
and the new orchestration system, ensuring smooth transition.
"""

from typing import Dict, Any, List, Optional
from pathlib import Path


class LegacyConfigAdapter:
    """
    Adapts legacy configuration formats to work with new orchestration system
    """
    
    @staticmethod
    def adapt_table_config(legacy_table_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Convert legacy table configuration to new format
        
        Args:
            legacy_table_config: Original table configuration
            
        Returns:
            Adapted configuration compatible with orchestration system
        """
        adapted_config = legacy_table_config.copy()
        
        # Handle read_config adaptations
        read_config = adapted_config.get('read_config', {})
        
        # Map legacy fields to new format
        if 'source_table_name' in read_config and 'source_schema_name' in read_config:
            source_table = read_config['source_table_name']
            source_schema = read_config['source_schema_name']
            read_config['source_table_full_name'] = f"{source_schema}.{source_table}"
        
        # Handle write_config adaptations
        write_config = adapted_config.get('write_config', {})
        
        # Map write_mode to write_type for legacy compatibility
        write_mode = write_config.get('write_mode', 'replace')
        if write_mode == 'replace':
            write_config['write_type'] = 'trunc_n_load'
        elif write_mode == 'append':
            write_config['write_type'] = 'insert'
        elif write_mode == 'upsert':
            write_config['write_type'] = 'upsert'
            # Handle upsert keys
            if 'upsert_keys' in write_config:
                write_config['unique_columns'] = write_config['upsert_keys']
        
        return adapted_config
    
    @staticmethod
    def adapt_project_config(legacy_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Adapt project-level configuration for orchestration compatibility
        
        Args:
            legacy_config: Original project configuration
            
        Returns:
            Adapted configuration
        """
        adapted_config = legacy_config.copy()
        
        # Ensure project_settings exists
        if 'project_settings' not in adapted_config:
            adapted_config['project_settings'] = {}
        
        project_settings = adapted_config['project_settings']
        
        # Add default orchestration settings if missing
        if 'flow_name' not in project_settings:
            job_name = project_settings.get('job_name', 'default_job')
            project_settings['flow_name'] = f"{job_name}_flow"
        
        if 'retry_count' not in project_settings:
            project_settings['retry_count'] = 2
            
        if 'retry_delay_seconds' not in project_settings:
            project_settings['retry_delay_seconds'] = 60
            
        if 'task_runner' not in project_settings:
            project_settings['task_runner'] = 'sequential'
            
        if 'enable_data_validation' not in project_settings:
            project_settings['enable_data_validation'] = True
        
        # Adapt table configurations
        if 'tables_to_process' in project_settings:
            adapted_tables = []
            for table_config in project_settings['tables_to_process']:
                adapted_table = LegacyConfigAdapter.adapt_table_config(table_config)
                adapted_tables.append(adapted_table)
            project_settings['tables_to_process'] = adapted_tables
        
        return adapted_config
    
    @staticmethod
    def create_source_table_full_name(read_config: Dict[str, Any]) -> str:
        """
        Create full table name from schema and table components
        
        Args:
            read_config: Read configuration containing schema and table info
            
        Returns:
            Full table name in format schema.table
        """
        schema = read_config.get('source_schema_name', 'dbo')
        table = read_config.get('source_table_name', '')
        
        if not table:
            raise ValueError("source_table_name is required in read_config")
        
        return f"{schema}.{table}"
    
    @staticmethod
    def extract_legacy_config_format(orchestration_config: Dict[str, Any]) -> Dict[str, Any]:
        """
        Extract configuration in legacy format for backward compatibility
        
        Args:
            orchestration_config: New orchestration configuration
            
        Returns:
            Configuration in legacy format
        """
        legacy_config = {}
        
        # Extract basic settings
        if 'project_settings' in orchestration_config:
            project_settings = orchestration_config['project_settings']
            
            legacy_config['job_name'] = project_settings.get('job_name')
            legacy_config['job_description'] = project_settings.get('job_description')
            legacy_config['source_type'] = project_settings.get('source_type')
            legacy_config['test_mode'] = project_settings.get('test_mode', True)
            legacy_config['project_dest_stage_schema'] = project_settings.get('project_dest_stage_schema')
            legacy_config['project_dest_prod_schema'] = project_settings.get('project_dest_prod_schema')
            legacy_config['tables_to_process'] = project_settings.get('tables_to_process', [])
        
        # Copy database configurations
        for config_type in ['source_config', 'dest_config', 'logging_config']:
            if config_type in orchestration_config:
                legacy_config[config_type] = orchestration_config[config_type]
        
        return legacy_config
    
    @staticmethod
    def validate_legacy_compatibility(config: Dict[str, Any]) -> List[str]:
        """
        Validate that configuration is compatible with legacy functions
        
        Args:
            config: Configuration to validate
            
        Returns:
            List of validation warnings/errors
        """
        warnings = []
        
        # Check required fields for legacy compatibility
        if 'tables_to_process' not in config:
            warnings.append("tables_to_process is required")
        
        if 'source_config' not in config:
            warnings.append("source_config is required for database connections")
        
        if 'dest_config' not in config:
            warnings.append("dest_config is required for database connections")
        
        # Validate table configurations
        tables = config.get('tables_to_process', [])
        for i, table_config in enumerate(tables):
            table_name = table_config.get('table_name', f'table_{i}')
            
            # Check read_config
            read_config = table_config.get('read_config', {})
            if not read_config:
                warnings.append(f"Table {table_name}: read_config is required")
            
            # Check write_config
            write_config = table_config.get('write_config', {})
            if not write_config:
                warnings.append(f"Table {table_name}: write_config is required")
            
            if not write_config.get('dest_table_name'):
                warnings.append(f"Table {table_name}: dest_table_name is required in write_config")
        
        return warnings


def ensure_legacy_compatibility(config: Dict[str, Any]) -> Dict[str, Any]:
    """
    Ensure configuration is compatible with both legacy and new systems
    
    Args:
        config: Configuration to make compatible
        
    Returns:
        Compatible configuration
    """
    # Adapt configuration for orchestration
    adapted_config = LegacyConfigAdapter.adapt_project_config(config)
    
    # Validate compatibility
    warnings = LegacyConfigAdapter.validate_legacy_compatibility(adapted_config)
    if warnings:
        print("Configuration compatibility warnings:")
        for warning in warnings:
            print(f"  - {warning}")
    
    return adapted_config


def create_legacy_table_config(
    table_name: str,
    source_table_name: str,
    source_schema_name: str = 'dbo',
    dest_table_name: str = None,
    custom_query: str = None,
    write_mode: str = 'replace',
    upsert_keys: List[str] = None
) -> Dict[str, Any]:
    """
    Helper function to create table configuration in the correct format
    
    Args:
        table_name: Logical table name for the ETL process
        source_table_name: Physical source table name
        source_schema_name: Source schema name
        dest_table_name: Destination table name (defaults to table_name)
        custom_query: Optional custom SQL query
        write_mode: How to write data (replace, append, upsert)
        upsert_keys: Keys for upsert operations
        
    Returns:
        Properly formatted table configuration
    """
    if dest_table_name is None:
        dest_table_name = table_name
    
    config = {
        'table_name': table_name,
        'read_config': {
            'source_table_name': source_table_name,
            'source_schema_name': source_schema_name,
            'source_table_full_name': f"{source_schema_name}.{source_table_name}"
        },
        'write_config': {
            'dest_table_name': dest_table_name,
            'write_mode': write_mode
        }
    }
    
    # Add custom query if provided
    if custom_query:
        config['read_config']['custom_query'] = custom_query
    
    # Add upsert configuration if needed
    if write_mode == 'upsert' and upsert_keys:
        config['write_config']['upsert_keys'] = upsert_keys
        config['write_config']['unique_columns'] = upsert_keys
    
    return config

