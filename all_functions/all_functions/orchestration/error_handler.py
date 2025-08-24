"""
Enhanced Error Handling for ETL Operations

Provides comprehensive error handling, retry logic, and graceful degradation
for the ETL orchestration system.
"""

import logging
import traceback
from typing import Dict, Any, Optional, Callable, List
from functools import wraps
from contextlib import contextmanager
import time


class ETLError(Exception):
    """Base exception for ETL operations"""
    pass


class DataExtractionError(ETLError):
    """Error during data extraction"""
    pass


class DataValidationError(ETLError):
    """Error during data validation"""
    pass


class DataLoadError(ETLError):
    """Error during data loading"""
    pass


class ConfigurationError(ETLError):
    """Error in configuration"""
    pass


class ErrorHandler:
    """
    Centralized error handling for ETL operations
    """
    
    def __init__(self, logger: Optional[logging.Logger] = None):
        self.logger = logger or logging.getLogger(__name__)
        self.error_counts = {}
    
    def handle_extraction_error(
        self, 
        error: Exception, 
        table_name: str, 
        context: Dict[str, Any] = None
    ) -> None:
        """Handle data extraction errors"""
        error_msg = f"Data extraction failed for table '{table_name}': {str(error)}"
        self.logger.error(error_msg)
        
        if context:
            self.logger.error(f"Context: {context}")
        
        # Track error for reporting
        self._track_error('extraction', table_name, error)
        
        raise DataExtractionError(error_msg) from error
    
    def handle_validation_error(
        self, 
        error: Exception, 
        table_name: str, 
        validation_results: Dict[str, Any] = None
    ) -> None:
        """Handle data validation errors"""
        error_msg = f"Data validation failed for table '{table_name}': {str(error)}"
        self.logger.error(error_msg)
        
        if validation_results:
            failed_checks = validation_results.get('failed_checks', [])
            self.logger.error(f"Failed validation checks: {failed_checks}")
        
        self._track_error('validation', table_name, error)
        
        # For validation errors, we might want to continue with warnings
        # rather than stopping the entire process
        raise DataValidationError(error_msg) from error
    
    def handle_load_error(
        self, 
        error: Exception, 
        table_name: str, 
        load_type: str = 'unknown'
    ) -> None:
        """Handle data loading errors"""
        error_msg = f"Data loading ({load_type}) failed for table '{table_name}': {str(error)}"
        self.logger.error(error_msg)
        
        self._track_error('loading', table_name, error)
        
        raise DataLoadError(error_msg) from error
    
    def handle_configuration_error(
        self, 
        error: Exception, 
        config_type: str = 'unknown'
    ) -> None:
        """Handle configuration errors"""
        error_msg = f"Configuration error ({config_type}): {str(error)}"
        self.logger.error(error_msg)
        
        self._track_error('configuration', config_type, error)
        
        raise ConfigurationError(error_msg) from error
    
    def _track_error(self, error_type: str, context: str, error: Exception) -> None:
        """Track errors for reporting and analysis"""
        key = f"{error_type}_{context}"
        if key not in self.error_counts:
            self.error_counts[key] = 0
        self.error_counts[key] += 1
        
        # Log stack trace for debugging
        self.logger.debug(f"Stack trace for {key}:", exc_info=True)
    
    def get_error_summary(self) -> Dict[str, int]:
        """Get summary of all errors encountered"""
        return self.error_counts.copy()
    
    def reset_error_tracking(self) -> None:
        """Reset error tracking counters"""
        self.error_counts.clear()


def with_error_handling(
    error_handler: ErrorHandler,
    error_type: str = 'general',
    reraise: bool = True,
    default_return: Any = None
):
    """
    Decorator for adding error handling to functions
    
    Args:
        error_handler: ErrorHandler instance
        error_type: Type of error for categorization
        reraise: Whether to reraise the exception
        default_return: Default return value if error is caught
    """
    def decorator(func: Callable):
        @wraps(func)
        def wrapper(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                # Log the error
                error_handler.logger.error(
                    f"Error in {func.__name__} ({error_type}): {str(e)}"
                )
                
                # Track the error
                error_handler._track_error(error_type, func.__name__, e)
                
                if reraise:
                    raise
                else:
                    return default_return
        return wrapper
    return decorator


def with_retries(
    max_retries: int = 3,
    delay_seconds: float = 1.0,
    backoff_factor: float = 2.0,
    exceptions: tuple = (Exception,)
):
    """
    Decorator for adding retry logic to functions
    
    Args:
        max_retries: Maximum number of retry attempts
        delay_seconds: Initial delay between retries
        backoff_factor: Multiplier for delay on each retry
        exceptions: Tuple of exceptions to retry on
    """
    def decorator(func: Callable):
        @wraps(func)
        def wrapper(*args, **kwargs):
            last_exception = None
            delay = delay_seconds
            
            for attempt in range(max_retries + 1):
                try:
                    return func(*args, **kwargs)
                except exceptions as e:
                    last_exception = e
                    
                    if attempt < max_retries:
                        logging.getLogger(__name__).warning(
                            f"Attempt {attempt + 1} failed for {func.__name__}: {str(e)}. "
                            f"Retrying in {delay:.1f} seconds..."
                        )
                        time.sleep(delay)
                        delay *= backoff_factor
                    else:
                        logging.getLogger(__name__).error(
                            f"All {max_retries + 1} attempts failed for {func.__name__}"
                        )
                        raise last_exception
            
            # This shouldn't be reached, but just in case
            raise last_exception
        
        return wrapper
    return decorator


@contextmanager
def error_context(
    operation: str,
    table_name: str = None,
    error_handler: ErrorHandler = None
):
    """
    Context manager for handling errors in specific operations
    
    Args:
        operation: Name of the operation being performed
        table_name: Name of the table being processed
        error_handler: ErrorHandler instance
    """
    logger = logging.getLogger(__name__)
    context_info = f"{operation}"
    if table_name:
        context_info += f" for table '{table_name}'"
    
    logger.info(f"Starting {context_info}")
    
    try:
        yield
        logger.info(f"Completed {context_info}")
    except Exception as e:
        error_msg = f"Failed {context_info}: {str(e)}"
        logger.error(error_msg)
        
        if error_handler:
            # Use appropriate error handling based on operation type
            if 'extract' in operation.lower():
                error_handler.handle_extraction_error(e, table_name or 'unknown')
            elif 'validat' in operation.lower():
                error_handler.handle_validation_error(e, table_name or 'unknown')
            elif 'load' in operation.lower():
                error_handler.handle_load_error(e, table_name or 'unknown', operation)
            else:
                error_handler._track_error('general', operation, e)
        
        raise


def safe_execute(
    func: Callable,
    args: tuple = (),
    kwargs: dict = None,
    default_return: Any = None,
    log_errors: bool = True
) -> Any:
    """
    Safely execute a function with error handling
    
    Args:
        func: Function to execute
        args: Positional arguments for the function
        kwargs: Keyword arguments for the function
        default_return: Value to return if function fails
        log_errors: Whether to log errors
        
    Returns:
        Function result or default_return if function fails
    """
    if kwargs is None:
        kwargs = {}
    
    try:
        return func(*args, **kwargs)
    except Exception as e:
        if log_errors:
            logging.getLogger(__name__).error(
                f"Error executing {func.__name__}: {str(e)}"
            )
        return default_return


class GracefulFailureHandler:
    """
    Handles graceful degradation when components fail
    """
    
    def __init__(self):
        self.failed_components = set()
        self.logger = logging.getLogger(__name__)
    
    def mark_component_failed(self, component: str, reason: str = None) -> None:
        """Mark a component as failed"""
        self.failed_components.add(component)
        self.logger.warning(f"Component '{component}' marked as failed: {reason}")
    
    def is_component_failed(self, component: str) -> bool:
        """Check if a component is marked as failed"""
        return component in self.failed_components
    
    def get_alternative_action(self, component: str) -> Optional[str]:
        """Get alternative action when a component has failed"""
        alternatives = {
            'great_expectations': 'basic_validation',
            'prefect_ui': 'console_logging',
            'cloud_storage': 'local_storage',
            'email_notifications': 'console_alerts'
        }
        return alternatives.get(component)
    
    def reset_component(self, component: str) -> None:
        """Reset a component's failure status"""
        if component in self.failed_components:
            self.failed_components.remove(component)
            self.logger.info(f"Component '{component}' reset and available again")


# Global instances for convenience
default_error_handler = ErrorHandler()
graceful_failure_handler = GracefulFailureHandler()

