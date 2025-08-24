"""
Flow Factory for Dynamic Flow Creation

This module provides a factory pattern for creating Prefect flows dynamically
based on project configurations. It supports creating custom flows and
composing reusable flow patterns.
"""

from typing import Dict, Any, List, Optional, Callable
from pathlib import Path
from prefect import flow, get_run_logger
from prefect.task_runners import SequentialTaskRunner, ConcurrentTaskRunner

from .flows import standard_etl_flow, sql_to_parquet_flow, data_validation_flow
from .config_manager import ConfigManager


class FlowFactory:
    """
    Factory for creating and registering Prefect flows based on project configurations.
    """
    
    def __init__(self):
        self.registered_patterns = {
            'standard_etl': standard_etl_flow,
            'sql_to_parquet': sql_to_parquet_flow,
            'data_validation': data_validation_flow
        }
    
    def create_project_flow(
        self,
        project_path: str,
        flow_pattern: str = "standard_etl",
        custom_config: Optional[Dict[str, Any]] = None
    ) -> Callable:
        """
        Create a Prefect flow for a specific project
        
        Args:
            project_path: Path to the project configuration directory
            flow_pattern: Type of flow pattern to use
            custom_config: Optional custom configuration overrides
        
        Returns:
            Configured Prefect flow function
        """
        config_manager = ConfigManager(project_path)
        project_config = config_manager.get_project_config()
        
        # Get base flow pattern
        if flow_pattern not in self.registered_patterns:
            raise ValueError(f"Unknown flow pattern: {flow_pattern}. Available: {list(self.registered_patterns.keys())}")
        
        base_flow = self.registered_patterns[flow_pattern]
        
        # Create project-specific flow
        flow_name = project_config.flow_name or f"{project_config.job_name}_{flow_pattern}"
        
        @flow(
            name=flow_name,
            description=f"{flow_pattern} flow for project {project_config.job_name}",
            retries=project_config.retry_count,
            retry_delay_seconds=project_config.retry_delay_seconds,
            task_runner=self._get_task_runner(project_config.task_runner),
            version="1.0.0"
        )
        def project_flow(**kwargs):
            # Merge custom config if provided
            if custom_config:
                # Update project configuration with custom overrides
                for key, value in custom_config.items():
                    config_manager.update_config(key, value)
            
            # Execute the base flow with project path
            return base_flow(project_path=project_path, **kwargs)
        
        return project_flow
    
    def create_multi_project_flow(
        self,
        project_paths: List[str],
        flow_pattern: str = "standard_etl",
        parallel_execution: bool = False
    ) -> Callable:
        """
        Create a flow that orchestrates multiple projects
        
        Args:
            project_paths: List of project configuration directories
            flow_pattern: Type of flow pattern to use for each project
            parallel_execution: Whether to run projects in parallel
        
        Returns:
            Multi-project orchestration flow
        """
        
        @flow(
            name=f"multi_project_{flow_pattern}_flow",
            description=f"Multi-project {flow_pattern} orchestration",
            version="1.0.0"
        )
        def multi_project_flow(**kwargs):
            logger = get_run_logger()
            logger.info(f"Starting multi-project flow for {len(project_paths)} projects")
            
            results = {}
            
            if parallel_execution:
                # Execute projects in parallel (future enhancement)
                logger.info("Parallel execution not yet implemented, running sequentially")
            
            # Sequential execution
            for project_path in project_paths:
                project_name = Path(project_path).name
                logger.info(f"Processing project: {project_name}")
                
                try:
                    project_flow = self.create_project_flow(project_path, flow_pattern)
                    result = project_flow(**kwargs)
                    results[project_name] = result
                    logger.info(f"Completed project: {project_name}")
                    
                except Exception as e:
                    logger.error(f"Failed to process project {project_name}: {str(e)}")
                    results[project_name] = {'error': str(e)}
            
            return results
        
        return multi_project_flow
    
    def create_custom_flow(
        self,
        flow_name: str,
        flow_description: str,
        tasks: List[Dict[str, Any]],
        project_path: Optional[str] = None
    ) -> Callable:
        """
        Create a custom flow from a list of task definitions
        
        Args:
            flow_name: Name for the custom flow
            flow_description: Description of the flow
            tasks: List of task definitions with type and parameters
            project_path: Optional project path for configuration
        
        Returns:
            Custom Prefect flow
        """
        
        @flow(
            name=flow_name,
            description=flow_description,
            version="1.0.0"
        )
        def custom_flow(**kwargs):
            logger = get_run_logger()
            logger.info(f"Starting custom flow: {flow_name}")
            
            results = []
            
            # Load project configuration if provided
            config_manager = None
            if project_path:
                config_manager = ConfigManager(project_path)
            
            # Execute tasks in sequence
            for i, task_def in enumerate(tasks):
                task_type = task_def.get('type')
                task_params = task_def.get('parameters', {})
                
                logger.info(f"Executing task {i+1}/{len(tasks)}: {task_type}")
                
                try:
                    result = self._execute_task(task_type, task_params, config_manager)
                    results.append(result)
                    
                except Exception as e:
                    logger.error(f"Task {i+1} failed: {str(e)}")
                    results.append({'error': str(e)})
            
            return results
        
        return custom_flow
    
    def register_flow_pattern(self, name: str, flow_func: Callable) -> None:
        """
        Register a new flow pattern
        
        Args:
            name: Pattern name
            flow_func: Flow function to register
        """
        self.registered_patterns[name] = flow_func
    
    def list_flow_patterns(self) -> List[str]:
        """List all available flow patterns"""
        return list(self.registered_patterns.keys())
    
    def _get_task_runner(self, runner_type: str):
        """Get appropriate task runner based on configuration"""
        if runner_type == "concurrent":
            return ConcurrentTaskRunner()
        else:
            return SequentialTaskRunner()
    
    def _execute_task(
        self,
        task_type: str,
        parameters: Dict[str, Any],
        config_manager: Optional[ConfigManager]
    ) -> Any:
        """Execute a single task based on type and parameters"""
        from .tasks import (
            extract_data_task,
            transform_data_task,
            validate_data_task,
            load_staging_task,
            promote_to_prod_task,
            cleanup_task
        )
        
        task_mapping = {
            'extract': extract_data_task,
            'transform': transform_data_task,
            'validate': validate_data_task,
            'load_staging': load_staging_task,
            'promote': promote_to_prod_task,
            'cleanup': cleanup_task
        }
        
        if task_type not in task_mapping:
            raise ValueError(f"Unknown task type: {task_type}")
        
        task_func = task_mapping[task_type]
        
        # Add configuration context if available
        if config_manager and 'table_config' in parameters:
            # Enhance table config with project context
            table_config = parameters['table_config']
            if isinstance(table_config, str):
                # Look up table config by name
                table_configs = config_manager.get_table_configs()
                matching_config = next(
                    (t for t in table_configs if t.table_name == table_config),
                    None
                )
                if matching_config:
                    parameters['table_config'] = matching_config.dict()
        
        return task_func(**parameters)


# Convenience functions for common flow creation patterns

def create_project_etl_flow(project_path: str) -> Callable:
    """
    Convenience function to create a standard ETL flow for a project
    
    Args:
        project_path: Path to project configuration directory
    
    Returns:
        Configured standard ETL flow
    """
    factory = FlowFactory()
    return factory.create_project_flow(project_path, "standard_etl")


def create_batch_processing_flow(project_paths: List[str]) -> Callable:
    """
    Convenience function to create a batch processing flow for multiple projects
    
    Args:
        project_paths: List of project configuration directories
    
    Returns:
        Multi-project batch processing flow
    """
    factory = FlowFactory()
    return factory.create_multi_project_flow(project_paths, "standard_etl")


def create_data_pipeline_flow(
    project_path: str,
    include_validation: bool = True,
    output_format: str = "database"
) -> Callable:
    """
    Create a comprehensive data pipeline flow
    
    Args:
        project_path: Path to project configuration directory
        include_validation: Whether to include data validation
        output_format: Output format (database, parquet, both)
    
    Returns:
        Comprehensive data pipeline flow
    """
    factory = FlowFactory()
    
    if output_format == "parquet":
        return factory.create_project_flow(project_path, "sql_to_parquet")
    elif output_format == "both":
        # Custom flow that does both database load and parquet export
        @flow(name="comprehensive_data_pipeline", version="1.0.0")
        def comprehensive_flow(**kwargs):
            # First run standard ETL
            etl_flow = factory.create_project_flow(project_path, "standard_etl")
            etl_result = etl_flow(**kwargs)
            
            # Then export to parquet
            parquet_flow = factory.create_project_flow(project_path, "sql_to_parquet")
            parquet_result = parquet_flow(**kwargs)
            
            return {
                'etl_result': etl_result,
                'parquet_result': parquet_result
            }
        
        return comprehensive_flow
    else:
        return factory.create_project_flow(project_path, "standard_etl")
