"""
Unit tests for data quality functions
BONUS requirement: Unit tests for DQ checks
"""

import unittest
import pandas as pd
from pipeline import (
    validate_timestamp,
    validate_utilization,
    validate_oper_status,
    apply_dq_checks,
    DataQualityError
)


class TestDataQualityFunctions(unittest.TestCase):
    """Test suite for data quality validation functions"""
    
    def test_validate_timestamp_valid(self):
        """Test valid ISO 8601 timestamps"""
        valid_timestamps = [
            "2025-01-15T08:00:00Z",
            "2025-01-15T08:05:00Z",
            "2024-12-31T23:59:59Z"
        ]
        for ts in valid_timestamps:
            with self.subTest(ts=ts):
                self.assertTrue(validate_timestamp(ts))
    
    def test_validate_timestamp_invalid(self):
        """Test invalid timestamps"""
        invalid_timestamps = [
            "invalid-timestamp",
            "2025-13-01T00:00:00Z",  # Invalid month
            "not-a-date",
            "",
            None
        ]
        for ts in invalid_timestamps:
            with self.subTest(ts=ts):
                self.assertFalse(validate_timestamp(ts))
    
    def test_validate_utilization_valid(self):
        """Test valid utilization values (0-100)"""
        valid_values = [0, 50, 100, 0.5, 99.9, "50", "100"]
        for val in valid_values:
            with self.subTest(val=val):
                self.assertTrue(validate_utilization(val))
    
    def test_validate_utilization_invalid(self):
        """Test invalid utilization values"""
        invalid_values = [-1, 101, 150, "abc", None, ""]
        for val in invalid_values:
            with self.subTest(val=val):
                self.assertFalse(validate_utilization(val))
    
    def test_validate_oper_status_valid(self):
        """Test valid oper_status values (1 or 2)"""
        valid_values = [1, 2, "1", "2"]
        for val in valid_values:
            with self.subTest(val=val):
                self.assertTrue(validate_oper_status(val))
    
    def test_validate_oper_status_invalid(self):
        """Test invalid oper_status values"""
        invalid_values = [0, 3, 5, "abc", None, ""]
        for val in invalid_values:
            with self.subTest(val=val):
                self.assertFalse(validate_oper_status(val))
    
    def test_apply_dq_checks_all_valid(self):
        """Test DQ checks with all valid data"""
        device_inventory = pd.DataFrame({
            'device': ['edge-r1', 'core-sw1'],
            'site': ['SITE-A', 'SITE-B'],
            'vendor': ['Cisco', 'Arista'],
            'role': ['router', 'switch']
        })
        
        interface_stats = pd.DataFrame({
            'ts': ['2025-01-15T08:00:00Z', '2025-01-15T08:05:00Z'],
            'device': ['edge-r1', 'core-sw1'],
            'ifName': ['gi0/1', 'et1'],
            'util_in': [50, 60],
            'util_out': [40, 55],
            'admin_status': [1, 1],
            'oper_status': [1, 1]
        })
        
        syslog = pd.DataFrame({
            'ts': ['2025-01-15T08:00:00Z'],
            'device': ['edge-r1'],
            'severity': ['INFO'],
            'message': ['Test message']
        })
        
        clean_if, clean_syslog, invalid_df, _ = apply_dq_checks(
            interface_stats, device_inventory, syslog
        )
        
        self.assertEqual(len(clean_if), 2)
        self.assertEqual(len(clean_syslog), 1)
        self.assertEqual(len(invalid_df), 0)
    
    def test_apply_dq_checks_with_invalid_device(self):
        """Test DQ checks with invalid device"""
        device_inventory = pd.DataFrame({
            'device': ['edge-r1'],
            'site': ['SITE-A'],
            'vendor': ['Cisco'],
            'role': ['router']
        })
        
        interface_stats = pd.DataFrame({
            'ts': ['2025-01-15T08:00:00Z'],
            'device': ['unknown-device'],
            'ifName': ['gi0/1'],
            'util_in': [50],
            'util_out': [40],
            'admin_status': [1],
            'oper_status': [1]
        })
        
        syslog = pd.DataFrame()
        
        clean_if, clean_syslog, invalid_df, _ = apply_dq_checks(
            interface_stats, device_inventory, syslog
        )
        
        self.assertEqual(len(clean_if), 0)
        self.assertEqual(len(invalid_df), 1)
        self.assertIn('Device not in inventory', invalid_df['reason'].values[0])
    
    def test_apply_dq_checks_with_invalid_utilization(self):
        """Test DQ checks with out-of-range utilization"""
        device_inventory = pd.DataFrame({
            'device': ['edge-r1'],
            'site': ['SITE-A'],
            'vendor': ['Cisco'],
            'role': ['router']
        })
        
        interface_stats = pd.DataFrame({
            'ts': ['2025-01-15T08:00:00Z'],
            'device': ['edge-r1'],
            'ifName': ['gi0/1'],
            'util_in': [150],  # Invalid: > 100
            'util_out': [40],
            'admin_status': [1],
            'oper_status': [1]
        })
        
        syslog = pd.DataFrame()
        
        clean_if, clean_syslog, invalid_df, _ = apply_dq_checks(
            interface_stats, device_inventory, syslog
        )
        
        self.assertEqual(len(clean_if), 0)
        self.assertEqual(len(invalid_df), 1)
        self.assertIn('util_in', invalid_df['reason'].values[0])
    
    def test_apply_dq_checks_with_invalid_oper_status(self):
        """Test DQ checks with invalid oper_status (BONUS check)"""
        device_inventory = pd.DataFrame({
            'device': ['edge-r1'],
            'site': ['SITE-A'],
            'vendor': ['Cisco'],
            'role': ['router']
        })
        
        interface_stats = pd.DataFrame({
            'ts': ['2025-01-15T08:00:00Z'],
            'device': ['edge-r1'],
            'ifName': ['gi0/1'],
            'util_in': [50],
            'util_out': [40],
            'admin_status': [1],
            'oper_status': [5]  # Invalid: must be 1 or 2
        })
        
        syslog = pd.DataFrame()
        
        clean_if, clean_syslog, invalid_df, _ = apply_dq_checks(
            interface_stats, device_inventory, syslog
        )
        
        self.assertEqual(len(clean_if), 0)
        self.assertEqual(len(invalid_df), 1)
        self.assertIn('oper_status', invalid_df['reason'].values[0])
    
    def test_data_quality_error_class(self):
        """Test DataQualityError class"""
        dq_error = DataQualityError()
        
        # Add some errors
        dq_error.add_error(
            {'device': 'test', 'value': 150},
            'Value out of range',
            'test_source'
        )
        dq_error.add_error(
            {'device': 'test2', 'value': 'abc'},
            'Invalid type',
            'test_source'
        )
        
        # Check errors were added
        self.assertEqual(len(dq_error.errors), 2)
        
        # Check DataFrame conversion
        df = dq_error.get_errors_df()
        self.assertEqual(len(df), 2)
        self.assertIn('reason', df.columns)
        self.assertIn('source', df.columns)


if __name__ == '__main__':
    # Run tests with verbose output
    unittest.main(verbosity=2)
