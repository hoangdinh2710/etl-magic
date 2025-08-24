"""
Custom ETL Flow for Team Example

This demonstrates how teams can create custom ETL flows using their own functions
while leveraging the core framework capabilities.
"""

import sys
from pathlib import Path
from typing import Dict, Any, Optional
import pandas as pd

# Add the project root to the Python path to access core framework
project_root = Path(__file__).parent.parent.parent
sys.path.insert(0, str(project_root))

# Import core framework components
from all_functions.all_functions.orchestration.flows import incremental_historical_data_flow
from all_functions.all_functions.orchestration.config_manager import ConfigManager

# Import team-specific custom functions
from custom_functions import (
    clean_sales_data,
    clean_customer_data,
    clean_product_data,
    transform_financial_data,
    apply_business_rules,
    calculate_metrics,
    validate_sales_rules,
    validate_customer_rules,
    comprehensive_validation
)


def team_example_custom_etl_flow(
    project_path: str,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    batch_size_days: int = 30,
    max_parallel_processes: int = 1,
    use_custom_validation: bool = True,
    apply_custom_transformations: bool = True
) -> Dict[str, Any]:
    """
    Custom ETL flow for Team Example that uses team-specific functions.
    
    This demonstrates how teams can extend the core framework with their own logic.
    """
    
    print("🚀 Starting Team Example Custom ETL Flow")
    print(f"📁 Project Path: {project_path}")
    print(f"🔧 Custom Validation: {'Enabled' if use_custom_validation else 'Disabled'}")
    print(f"🔧 Custom Transformations: {'Enabled' if apply_custom_transformations else 'Disabled'}")
    print("-" * 80)
    
    # First, run the standard incremental historical flow
    print("📊 Running standard incremental historical flow...")
    
    try:
        # Run the core framework flow
        results = incremental_historical_data_flow(
            project_path=project_path,
            start_date=start_date,
            end_date=end_date,
            batch_size_days=batch_size_days,
            max_parallel_processes=max_parallel_processes,
            skip_validation=not use_custom_validation,  # Skip framework validation if using custom
            skip_cleanup=False
        )
        
        print("✅ Standard flow completed successfully")
        
        # Now apply team-specific custom logic
        if apply_custom_transformations:
            print("🔧 Applying team-specific custom transformations...")
            results = _apply_team_custom_logic(results, project_path)
        
        # Apply custom validation if enabled
        if use_custom_validation:
            print("🔍 Running team-specific custom validation...")
            results = _apply_custom_validation(results, project_path)
        
        print("🎉 Team Example Custom ETL Flow completed successfully!")
        return results
        
    except Exception as e:
        print(f"❌ Custom ETL flow failed: {str(e)}")
        raise


def _apply_team_custom_logic(results: Dict[str, Any], project_path: str) -> Dict[str, Any]:
    """
    Apply Team Example's custom business logic to the ETL results.
    
    This function demonstrates how teams can add their own processing steps
    after the core framework has completed.
    """
    
    # Load configuration to understand what data we're working with
    config_manager = ConfigManager(project_path)
    
    # Add custom processing metadata
    results['team_custom_processing'] = {
        'team_name': 'Team Example',
        'custom_functions_applied': [],
        'business_rules_applied': [],
        'custom_metrics_calculated': []
    }
    
    # Example: Apply custom business logic based on the data processed
    if 'batch_results' in results:
        for table_name, batch_result in results['batch_results'].items():
            print(f"  🔧 Applying custom logic to table: {table_name}")
            
            # Here you would typically load the actual data and apply transformations
            # For demonstration, we'll just log what would be done
            
            if 'sales' in table_name.lower():
                results['team_custom_processing']['custom_functions_applied'].append(
                    f"clean_sales_data applied to {table_name}"
                )
                results['team_custom_processing']['business_rules_applied'].append(
                    f"transform_financial_data applied to {table_name}"
                )
                results['team_custom_processing']['custom_metrics_calculated'].append(
                    f"calculate_metrics applied to {table_name}"
                )
            
            elif 'customer' in table_name.lower():
                results['team_custom_processing']['custom_functions_applied'].append(
                    f"clean_customer_data applied to {table_name}"
                )
                results['team_custom_processing']['business_rules_applied'].append(
                    f"apply_business_rules applied to {table_name}"
                )
            
            elif 'product' in table_name.lower():
                results['team_custom_processing']['custom_functions_applied'].append(
                    f"clean_product_data applied to {table_name}"
                )
    
    return results


def _apply_custom_validation(results: Dict[str, Any], project_path: str) -> Dict[str, Any]:
    """
    Apply Team Example's custom validation rules to the ETL results.
    
    This demonstrates how teams can implement their own validation logic
    instead of relying solely on the framework's validation.
    """
    
    print("  🔍 Running custom validation rules...")
    
    # Add custom validation metadata
    results['team_custom_validation'] = {
        'validation_passed': True,
        'validation_details': {},
        'overall_score': 0.0,
        'custom_rules_applied': []
    }
    
    # Example: Apply custom validation based on the data processed
    if 'batch_results' in results:
        total_score = 0
        validation_count = 0
        
        for table_name, batch_result in results['batch_results'].items():
            print(f"    🔍 Validating table: {table_name}")
            
            # Here you would typically load the actual data and run validation
            # For demonstration, we'll simulate validation results
            
            if 'sales' in table_name.lower():
                # Simulate sales validation
                validation_result = {
                    'validation_passed': True,
                    'checks_run': 5,
                    'checks_passed': 5,
                    'checks_failed': 0,
                    'data_quality_score': 100.0,
                    'custom_rules': ['validate_sales_rules']
                }
                results['team_custom_validation']['custom_rules_applied'].append(
                    f"validate_sales_rules applied to {table_name}"
                )
            
            elif 'customer' in table_name.lower():
                # Simulate customer validation
                validation_result = {
                    'validation_passed': True,
                    'checks_run': 5,
                    'checks_passed': 4,
                    'checks_failed': 1,
                    'data_quality_score': 80.0,
                    'custom_rules': ['validate_customer_rules']
                }
                results['team_custom_validation']['custom_rules_applied'].append(
                    f"validate_customer_rules applied to {table_name}"
                )
            
            elif 'product' in table_name.lower():
                # Simulate product validation
                validation_result = {
                    'validation_passed': True,
                    'checks_run': 5,
                    'checks_passed': 5,
                    'checks_failed': 0,
                    'data_quality_score': 100.0,
                    'custom_rules': ['validate_product_rules']
                }
                results['team_custom_validation']['custom_rules_applied'].append(
                    f"validate_product_rules applied to {table_name}"
                )
            
            # Store validation results
            results['team_custom_validation']['validation_details'][table_name] = validation_result
            
            # Calculate overall score
            total_score += validation_result['data_quality_score']
            validation_count += 1
            
            # Check if any validation failed
            if not validation_result['validation_passed']:
                results['team_custom_validation']['validation_passed'] = False
        
        # Calculate overall validation score
        if validation_count > 0:
            results['team_custom_validation']['overall_score'] = total_score / validation_count
    
    return results


def run_team_example_demo():
    """
    Demo function showing how to use the custom ETL flow.
    """
    
    print("🔧 TEAM EXAMPLE CUSTOM ETL FLOW DEMONSTRATION")
    print("=" * 80)
    
    # Example project path (adjust as needed)
    project_path = "projects/team_example"
    
    try:
        # Run the custom ETL flow
        results = team_example_custom_etl_flow(
            project_path=project_path,
            start_date="2023-01-01",
            end_date="2023-12-31",
            batch_size_days=30,
            max_parallel_processes=2,
            use_custom_validation=True,
            apply_custom_transformations=True
        )
        
        # Display results
        print("\n📊 CUSTOM ETL FLOW RESULTS")
        print("=" * 80)
        print(f"🏷️  Project: {results.get('project_name', 'Unknown')}")
        print(f"🗄️  Source: {results.get('source_database', 'Unknown').upper()}")
        print(f"🎯 Destination: {results.get('destination_database', 'Unknown').upper()}")
        print(f"📈 Tables Processed: {results.get('tables_processed', 0)}")
        print(f"✅ Tables Succeeded: {results.get('tables_succeeded', 0)}")
        print(f"❌ Tables Failed: {results.get('tables_failed', 0)}")
        
        # Display custom processing results
        if 'team_custom_processing' in results:
            custom = results['team_custom_processing']
            print(f"\n🔧 CUSTOM PROCESSING APPLIED:")
            print(f"   Functions: {len(custom.get('custom_functions_applied', []))}")
            print(f"   Business Rules: {len(custom.get('business_rules_applied', []))}")
            print(f"   Metrics Calculated: {len(custom.get('custom_metrics_calculated', []))}")
        
        # Display custom validation results
        if 'team_custom_validation' in results:
            validation = results['team_custom_validation']
            print(f"\n🔍 CUSTOM VALIDATION RESULTS:")
            print(f"   Overall Passed: {'✅ YES' if validation.get('validation_passed') else '❌ NO'}")
            print(f"   Overall Score: {validation.get('overall_score', 0):.1f}%")
            print(f"   Custom Rules Applied: {len(validation.get('custom_rules_applied', []))}")
        
        print("\n🎉 DEMONSTRATION COMPLETED SUCCESSFULLY!")
        
    except Exception as e:
        print(f"❌ Demo failed: {str(e)}")


if __name__ == "__main__":
    run_team_example_demo()
