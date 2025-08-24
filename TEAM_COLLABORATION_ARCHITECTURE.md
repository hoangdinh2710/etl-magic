# Team Collaboration Architecture

## Overview

This document outlines the improved architecture for team collaboration in the ETL Magic framework. The new structure allows teams to maintain their own custom logic while leveraging the core framework capabilities.

## Architecture Principles

### 1. **Separation of Concerns**
- **Core Framework**: Handles common ETL patterns, database connections, orchestration
- **Team Projects**: Contain team-specific business logic, custom functions, and configurations
- **Shared Resources**: Common utilities and functions that multiple teams can use

### 2. **Team Autonomy**
- Teams can develop and maintain their own custom functions
- Teams can configure their own validation rules and business logic
- Teams can manage their own dependencies and requirements

### 3. **Framework Consistency**
- All teams use the same core framework for orchestration
- Standardized configuration patterns across teams
- Consistent error handling and monitoring

## Directory Structure

```
etl-magic/
├── all_functions/                    # Core framework (shared)
│   ├── orchestration/               # Prefect flows and tasks
│   ├── database_connector/          # Database connection management
│   ├── data_reader/                 # Data extraction logic
│   ├── data_writter/                # Data loading logic
│   └── utils.py                     # Common utilities
├── project_templates/                # Template configurations
├── projects/                        # Team projects
│   ├── team_a/                      # Team A's project
│   │   ├── config.yaml             # Team-specific configuration
│   │   ├── env.yaml                # Environment variables
│   │   ├── custom_functions/       # Team-specific logic
│   │   │   ├── __init__.py
│   │   │   ├── data_cleaners.py    # Custom data cleaning
│   │   │   ├── transformers.py     # Custom transformations
│   │   │   └── validators.py       # Custom validation
│   │   ├── custom_etl_flow.py      # Team-specific ETL flow
│   │   └── requirements.txt         # Team-specific dependencies
│   ├── team_b/                      # Team B's project
│   │   ├── config.yaml
│   │   ├── env.yaml
│   │   ├── custom_functions/
│   │   └── requirements.txt
│   └── shared/                      # Shared custom functions
│       ├── __init__.py
│       └── common_utils.py
├── examples/                         # Example scripts
└── docs/                            # Documentation
```

## Team Project Structure

### **Custom Functions Directory**
Each team maintains their own `custom_functions/` directory with:

- **`data_cleaners.py`**: Functions for cleaning team-specific data sources
- **`transformers.py`**: Functions for applying team-specific business rules
- **`validators.py`**: Functions for team-specific data validation
- **`__init__.py`**: Exports all custom functions for easy importing

### **Custom ETL Flow**
Teams can create their own ETL flows that:
1. Use the core framework for orchestration
2. Apply team-specific custom logic
3. Use team-specific validation rules
4. Maintain team-specific configurations

### **Team Configuration**
Each team's `config.yaml` includes:
- Standard framework configuration
- Team-specific custom function settings
- Team-specific validation rules
- Team-specific business logic configuration

## Implementation Examples

### **1. Team Custom Functions**

```python
# projects/team_a/custom_functions/data_cleaners.py
def clean_sales_data(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """Team A's custom sales data cleaning logic"""
    # Team-specific cleaning rules
    return df_clean

# projects/team_a/custom_functions/__init__.py
from .data_cleaners import clean_sales_data
from .transformers import apply_business_rules
from .validators import validate_sales_rules

__all__ = ['clean_sales_data', 'apply_business_rules', 'validate_sales_rules']
```

### **2. Team Custom ETL Flow**

```python
# projects/team_a/custom_etl_flow.py
from all_functions.all_functions.orchestration.flows import incremental_historical_data_flow
from custom_functions import clean_sales_data, apply_business_rules

def team_a_custom_etl_flow(project_path: str, **kwargs):
    # Run core framework flow
    results = incremental_historical_data_flow(project_path, **kwargs)
    
    # Apply team-specific logic
    results = apply_team_a_custom_logic(results)
    
    return results
```

### **3. Team Configuration**

```yaml
# projects/team_a/config.yaml
team_custom_functions:
  data_cleaning:
    enable_outlier_detection: true
    outlier_std_threshold: 3.0
  
  business_transformations:
    enable_customer_classification: true
    customer_tiers:
      platinum_threshold: 10000
      gold_threshold: 5000

tables_to_process:
  - table_name: "sales_transactions"
    team_custom_processing:
      apply_cleaning: true
      apply_transformations: true
      custom_functions:
        - "clean_sales_data"
        - "apply_business_rules"
```

## Benefits of This Architecture

### **For Teams**
1. **Autonomy**: Teams can develop their own logic without affecting others
2. **Flexibility**: Teams can customize validation, cleaning, and transformation rules
3. **Maintainability**: Team-specific code is isolated and easier to maintain
4. **Testing**: Teams can test their custom logic independently

### **For the Organization**
1. **Consistency**: All teams use the same core framework
2. **Scalability**: New teams can be added without framework changes
3. **Knowledge Sharing**: Teams can share common utilities through the shared directory
4. **Maintenance**: Core framework changes benefit all teams

### **For Development**
1. **Parallel Development**: Multiple teams can work simultaneously
2. **Version Control**: Team-specific code can be managed separately
3. **Code Review**: Team-specific changes can be reviewed by team members
4. **Deployment**: Teams can deploy their custom logic independently

## Best Practices

### **1. Function Design**
- Keep custom functions focused and single-purpose
- Use consistent parameter patterns (DataFrame + optional config)
- Return clean, validated DataFrames
- Handle edge cases gracefully

### **2. Configuration Management**
- Use environment variables for sensitive information
- Keep team-specific settings in team config files
- Document all configuration options
- Use consistent naming conventions

### **3. Error Handling**
- Implement proper error handling in custom functions
- Log errors with sufficient detail
- Provide meaningful error messages
- Handle edge cases gracefully

### **4. Testing**
- Write unit tests for custom functions
- Test with sample data
- Validate function outputs
- Test error conditions

### **5. Documentation**
- Document all custom functions
- Explain business logic and rules
- Provide usage examples
- Keep documentation up to date

## Migration Guide

### **From Current Structure**
1. **Create team project directory**: `projects/team_name/`
2. **Move custom functions**: Create `custom_functions/` subdirectory
3. **Update imports**: Change from framework imports to local imports
4. **Test functionality**: Ensure custom logic still works
5. **Update documentation**: Document team-specific configurations

### **Example Migration**
```python
# Before (in all_functions)
from all_functions.custom_sales_logic import clean_sales_data

# After (in team project)
from custom_functions import clean_sales_data
```

## Team Onboarding

### **1. Setup Team Project**
```bash
# Create team project structure
mkdir -p projects/team_name/custom_functions
mkdir -p projects/team_name/data
mkdir -p projects/team_name/logs

# Copy template configuration
cp project_templates/standard_etl/config.yaml projects/team_name/
cp project_templates/standard_etl/env.template projects/team_name/env.yaml
```

### **2. Create Custom Functions**
```python
# projects/team_name/custom_functions/__init__.py
from .data_cleaners import *
from .transformers import *
from .validators import *

# projects/team_name/custom_functions/data_cleaners.py
def clean_team_data(df: pd.DataFrame, config: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """Team-specific data cleaning logic"""
    # Implementation here
    return df_clean
```

### **3. Configure Team Settings**
```yaml
# projects/team_name/config.yaml
project_settings:
  job_name: "team_name_custom_etl"
  flow_name: "team_name_custom_flow"

team_custom_functions:
  # Team-specific configuration
  data_cleaning:
    enable_custom_cleaning: true
```

### **4. Test and Deploy**
```bash
# Test custom functions
cd projects/team_name
python -c "from custom_functions import *; print('Import successful')"

# Run team ETL flow
python custom_etl_flow.py
```

## Troubleshooting

### **Common Issues**

#### **1. Import Errors**
```python
# Problem: Can't import custom functions
# Solution: Ensure __init__.py exports functions correctly
from .data_cleaners import clean_sales_data
__all__ = ['clean_sales_data']
```

#### **2. Configuration Issues**
```yaml
# Problem: Team settings not being applied
# Solution: Ensure team_custom_functions section is properly configured
team_custom_functions:
  data_cleaning:
    enable_custom_cleaning: true
```

#### **3. Path Issues**
```python
# Problem: Can't find project files
# Solution: Use relative paths from team project directory
project_path = "projects/team_name"
```

### **Debugging Tips**
1. **Check imports**: Ensure custom functions can be imported
2. **Verify paths**: Confirm file paths are correct
3. **Test functions**: Test custom functions independently
4. **Check logs**: Review error logs for specific issues
5. **Validate config**: Ensure YAML configuration is valid

## Future Enhancements

### **1. Plugin System**
- Develop a plugin architecture for custom functions
- Allow teams to package and distribute their functions
- Enable function sharing between teams

### **2. Configuration Management**
- Implement configuration validation
- Add configuration templates for common patterns
- Enable configuration inheritance

### **3. Testing Framework**
- Create testing utilities for custom functions
- Implement automated testing for team projects
- Add integration testing capabilities

### **4. Monitoring and Alerting**
- Add team-specific monitoring dashboards
- Implement custom alerting rules
- Enable performance tracking for custom functions

## Conclusion

This architecture provides a robust foundation for team collaboration while maintaining the benefits of a shared framework. Teams can develop and maintain their own custom logic while leveraging the core ETL capabilities, orchestration, and monitoring features.

The key to success is following the established patterns and maintaining clear separation between core framework functionality and team-specific customizations. This approach enables teams to work independently while ensuring consistency and maintainability across the organization.

