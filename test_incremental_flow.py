#!/usr/bin/env python3
"""
Test script for the Incremental Historical Data Flow

This script tests the basic functionality of the new flow without requiring
actual database connections or configurations.
"""

import sys
from pathlib import Path

# Add the project root to the Python path
project_root = Path(__file__).parent
sys.path.insert(0, str(project_root))

def test_flow_import():
    """Test that the incremental historical data flow can be imported"""
    try:
        from all_functions.all_functions.orchestration.flows import incremental_historical_data_flow
        print("✅ Successfully imported incremental_historical_data_flow")
        return True
    except ImportError as e:
        print(f"❌ Failed to import incremental_historical_data_flow: {e}")
        return False

def test_flow_signature():
    """Test that the flow has the expected function signature"""
    try:
        from all_functions.all_functions.orchestration.flows import incremental_historical_data_flow
        import inspect
        
        # Get function signature
        sig = inspect.signature(incremental_historical_data_flow)
        params = list(sig.parameters.keys())
        
        expected_params = [
            'project_path',
            'table_names',
            'start_date', 
            'end_date',
            'batch_size_days',
            'max_parallel_processes',
            'skip_validation',
            'skip_cleanup'
        ]
        
        # Check if all expected parameters are present
        missing_params = [p for p in expected_params if p not in params]
        if missing_params:
            print(f"❌ Missing expected parameters: {missing_params}")
            return False
        
        print("✅ Flow has expected function signature")
        print(f"   Parameters: {params}")
        return True
        
    except Exception as e:
        print(f"❌ Failed to check flow signature: {e}")
        return False

def test_helper_functions():
    """Test that the helper functions are available"""
    try:
        from all_functions.all_functions.orchestration.flows import (
            _validate_incremental_config,
            _process_historical_batches,
            _create_batch_table_config,
            _create_incremental_flow_summary_artifact
        )
        print("✅ Successfully imported all helper functions")
        return True
    except ImportError as e:
        print(f"❌ Failed to import helper functions: {e}")
        return False

def test_config_manager_import():
    """Test that the ConfigManager can be imported"""
    try:
        from all_functions.all_functions.orchestration.config_manager import ConfigManager
        print("✅ Successfully imported ConfigManager")
        return True
    except ImportError as e:
        print(f"❌ Failed to import ConfigManager: {e}")
        return False

def test_flow_documentation():
    """Test that the flow has proper documentation"""
    try:
        from all_functions.all_functions.orchestration.flows import incremental_historical_data_flow
        
        # Check if function has docstring
        if incremental_historical_data_flow.__doc__:
            doc_lines = incremental_historical_data_flow.__doc__.strip().split('\n')
            print("✅ Flow has documentation")
            print(f"   First line: {doc_lines[0]}")
            return True
        else:
            print("❌ Flow is missing documentation")
            return False
            
    except Exception as e:
        print(f"❌ Failed to check flow documentation: {e}")
        return False

def main():
    """Run all tests"""
    print("🧪 Testing Incremental Historical Data Flow")
    print("=" * 60)
    
    tests = [
        ("Flow Import", test_flow_import),
        ("Flow Signature", test_flow_signature),
        ("Helper Functions", test_helper_functions),
        ("Config Manager", test_config_manager_import),
        ("Flow Documentation", test_flow_documentation)
    ]
    
    passed = 0
    total = len(tests)
    
    for test_name, test_func in tests:
        print(f"\n🔍 Testing: {test_name}")
        print("-" * 40)
        
        try:
            if test_func():
                passed += 1
                print(f"✅ {test_name}: PASSED")
            else:
                print(f"❌ {test_name}: FAILED")
        except Exception as e:
            print(f"❌ {test_name}: ERROR - {e}")
    
    print("\n" + "=" * 60)
    print(f"📊 Test Results: {passed}/{total} tests passed")
    
    if passed == total:
        print("🎉 All tests passed! The incremental historical data flow is ready to use.")
        print("\n💡 Next steps:")
        print("   1. Configure your project using the template in project_templates/incremental_historical/")
        print("   2. Set up your database connections in env.yaml")
        print("   3. Run the example script: python examples/incremental_historical_example.py")
        print("   4. Check the comprehensive documentation: INCREMENTAL_HISTORICAL_FLOW_README.md")
    else:
        print("⚠️  Some tests failed. Please check the errors above.")
        return 1
    
    return 0

if __name__ == "__main__":
    sys.exit(main())
