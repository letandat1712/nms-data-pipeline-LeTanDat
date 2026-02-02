"""
Network Data Pipeline
"""
import pandas as pd
import json
from datetime import datetime, timedelta
import os


class DataQualityError:
    def __init__(self):
        self.errors = []
    
    def add_error(self, record, reason, source):
        error_record = record.copy()
        error_record['reason'] = reason
        error_record['source'] = source
        self.errors.append(error_record)
    
    def get_errors_df(self):
        if not self.errors:
            return pd.DataFrame()
        return pd.DataFrame(self.errors)


def ingest_device_inventory(filepath: str) -> pd.DataFrame:
    """Load device inventory from CSV"""
    df = pd.read_csv(filepath)
    print(f"Ingested {len(df)} devices from inventory")
    return df


def ingest_interface_stats(filepath: str) -> pd.DataFrame:
    """Load interface statistics from CSV"""
    df = pd.read_csv(filepath)
    print(f"Ingested {len(df)} interface stat records")
    return df


def ingest_syslog(filepath: str) -> pd.DataFrame:
    """Load syslog events from JSONL file"""
    # Read JSONL format
    records = []
    with open(filepath, 'r') as f:
        for line in f:
            records.append(json.loads(line.strip()))
    
    df = pd.DataFrame(records)
    print(f"Ingested {len(df)} syslog records")
    return df


def validate_timestamp(ts_str: str) -> bool:
    """Check if timestamp is valid ISO 8601 format"""
    try:
        datetime.fromisoformat(ts_str.replace('Z', '+00:00'))
        return True
    except (ValueError, AttributeError):
        return False


def validate_utilization(value: float) -> bool:
    """Check if utilization is numeric and between 0-100"""
    try:
        num_value = float(value)
        return 0 <= num_value <= 100
    except (ValueError, TypeError):
        return False


def validate_oper_status(value: int) -> bool:
    """Check if oper_status is 1 (up) or 2 (down)"""
    try:
        int_value = int(value)
        return int_value in [1, 2]
    except (ValueError, TypeError):
        return False


def apply_dq_checks(interface_stats: pd.DataFrame, device_inventory: pd.DataFrame, syslog: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, DataQualityError]:
    """Run DQ checks and separate valid/invalid records"""
    dq_errors = DataQualityError()
    valid_devices = set(device_inventory['device'].values)
    
    # Check each interface stat record against all DQ rules
    # Track invalid records separately for reporting
    valid_rows = []
    for idx, row in interface_stats.iterrows():
        record = row.to_dict()
        is_valid = True
        
        # Device must exist
        if row['device'] not in valid_devices:
            dq_errors.add_error(record, 'Device not in inventory', 'interface_stats')
            is_valid = False
        
        # Timestamp validation
        if not validate_timestamp(str(row['ts'])):
            dq_errors.add_error(record, 'Invalid timestamp format', 'interface_stats')
            is_valid = False
        
        # Utilization checks
        if not validate_utilization(row['util_in']):
            dq_errors.add_error(record, 'util_in not numeric or out of range 0-100', 'interface_stats')
            is_valid = False
        
        if not validate_utilization(row['util_out']):
            dq_errors.add_error(record, 'util_out not numeric or out of range 0-100', 'interface_stats')
            is_valid = False
        
        # Bonus check
        if not validate_oper_status(row['oper_status']):
            dq_errors.add_error(record, 'oper_status not in {1, 2}', 'interface_stats')
            is_valid = False
        
        if is_valid:
            valid_rows.append(idx)
    
    clean_interface_stats = interface_stats.loc[valid_rows].copy()
    
    # Same checks for syslog
    valid_syslog_rows = []
    for idx, row in syslog.iterrows():
        record = row.to_dict()
        is_valid = True
        
        if row['device'] not in valid_devices:
            dq_errors.add_error(record, 'Device not in inventory', 'syslog')
            is_valid = False
        
        if not validate_timestamp(str(row['ts'])):
            dq_errors.add_error(record, 'Invalid timestamp format', 'syslog')
            is_valid = False
        
        if is_valid:
            valid_syslog_rows.append(idx)
    
    clean_syslog = syslog.loc[valid_syslog_rows].copy()
    
    print(f"DQ Check: {len(clean_interface_stats)}/{len(interface_stats)} interface stat records passed")
    print(f"DQ Check: {len(clean_syslog)}/{len(syslog)} syslog records passed")
    print(f"DQ Check: {len(dq_errors.errors)} total errors found")
    
    return clean_interface_stats, clean_syslog, dq_errors.get_errors_df(), dq_errors


def transform_and_join(interface_stats: pd.DataFrame, device_inventory: pd.DataFrame, syslog: pd.DataFrame) -> pd.DataFrame:
    """Join interface stats with device info and matching syslog (±5 min window)"""
    interface_stats['ts_dt'] = pd.to_datetime(interface_stats['ts'])
    syslog['ts_dt'] = pd.to_datetime(syslog['ts'])
    
    # First join with device inventory to get site/vendor/role
    joined = interface_stats.merge(device_inventory, on='device', how='left')
    
    result_rows = []
    
    # For each interface record, find matching syslog events
    for idx, row in joined.iterrows():
        device = row['device']
        ts = row['ts_dt']
        
        # Match syslog within ±5 min window (requirement)
        time_lower = ts - timedelta(minutes=5)
        time_upper = ts + timedelta(minutes=5)
        
        matching_logs = syslog[(syslog['device'] == device) &
                               (syslog['ts_dt'] >= time_lower) &
                               (syslog['ts_dt'] <= time_upper)]
        
        # If multiple syslog events match, create one row per match
        if len(matching_logs) > 0:
            for _, log in matching_logs.iterrows():
                result_row = {
                    'ts': row['ts'],
                    'device': row['device'],
                    'site': row['site'],
                    'vendor': row['vendor'],
                    'role': row['role'],
                    'ifName': row['ifName'],
                    'util_in': row['util_in'],
                    'util_out': row['util_out'],
                    'oper_status': row['oper_status'],
                    'syslog_severity': log['severity'],
                    'syslog_msg': log['message']
                }
                result_rows.append(result_row)
        else:
            # No match - add with null syslog fields
            result_row = {
                'ts': row['ts'],
                'device': row['device'],
                'site': row['site'],
                'vendor': row['vendor'],
                'role': row['role'],
                'ifName': row['ifName'],
                'util_in': row['util_in'],
                'util_out': row['util_out'],
                'oper_status': row['oper_status'],
                'syslog_severity': None,
                'syslog_msg': None
            }
            result_rows.append(result_row)
    
    result_df = pd.DataFrame(result_rows)
    print(f"Transform: Created {len(result_df)} joined records")
    
    return result_df


def generate_analytics(joined_df: pd.DataFrame, output_dir: str = 'output') -> None:
    """Create summary CSVs and charts"""
    import matplotlib.pyplot as plt
    
    os.makedirs(output_dir, exist_ok=True)
    
    # Calculate max utilization per record (max of in/out)
    joined_df['util_in'] = pd.to_numeric(joined_df['util_in'])
    joined_df['util_out'] = pd.to_numeric(joined_df['util_out'])
    joined_df['max_util'] = joined_df[['util_in', 'util_out']].max(axis=1)
    
    # Aggregate by device: avg in/out, max utilization
    summary = joined_df.groupby('device').agg({
        'util_in': 'mean',
        'util_out': 'mean',
        'max_util': 'max',
    }).reset_index()
    
    summary.columns = ['device', 'avg_util_in', 'avg_util_out', 'max_utilization']
    
    # Count ERROR severity syslog events per device
    error_counts = joined_df[joined_df['syslog_severity'] == 'ERROR'].groupby('device').size().reset_index(name='error_count')
    summary = summary.merge(error_counts, on='device', how='left')
    summary['error_count'] = summary['error_count'].fillna(0).astype(int)
    summary['avg_utilization'] = (summary['avg_util_in'] + summary['avg_util_out']) / 2
    summary = summary[['device', 'avg_utilization', 'max_utilization', 'error_count']]
    
    csv_path = os.path.join(output_dir, 'device_summary.csv')
    summary.to_csv(csv_path, index=False)
    print(f"Analytics: Saved device summary to {csv_path}")
    print("\nDevice Summary:")
    print(summary.to_string(index=False))
    
    # Bonus: visualization - plot top 3 devices over time
    chart_df = joined_df.copy()
    chart_df['ts_dt'] = pd.to_datetime(chart_df['ts'])
    chart_df = chart_df.sort_values('ts_dt')
    
    plt.figure(figsize=(12, 6))
    top_devices = summary.nlargest(3, 'max_utilization')['device'].values
    
    for device in top_devices:
        device_data = chart_df[chart_df['device'] == device]
        if len(device_data) > 0:
            plt.plot(device_data['ts_dt'], device_data['util_in'], marker='o', label=f'{device} (in)')
            plt.plot(device_data['ts_dt'], device_data['util_out'], marker='s', label=f'{device} (out)', linestyle='--')
    
    plt.xlabel('Timestamp')
    plt.ylabel('Utilization (%)')
    plt.title('Interface Utilization Over Time (Top 3 Devices)')
    plt.legend(bbox_to_anchor=(1.05, 1), loc='upper left')
    plt.grid(True, alpha=0.3)
    plt.xticks(rotation=45)
    plt.tight_layout()
    
    chart_path = os.path.join(output_dir, 'utilization_chart.png')
    plt.savefig(chart_path, dpi=150, bbox_inches='tight')
    print(f"Analytics: Saved visualization to {chart_path}")
    plt.close()
    
    # Top 5 interfaces
    top_interfaces = joined_df.nlargest(5, 'max_util')[['device', 'ifName', 'util_in', 'util_out', 'max_util', 'ts']].copy()
    top_interfaces.columns = ['device', 'interface', 'util_in', 'util_out', 'max_utilization', 'timestamp']
    
    top_if_path = os.path.join(output_dir, 'top_5_interfaces.csv')
    top_interfaces.to_csv(top_if_path, index=False)
    print(f"Analytics: Saved top 5 interfaces to {top_if_path}")
    print("\nTop 5 Most Utilized Interfaces:")
    print(top_interfaces.to_string(index=False))


def main():
    print("=" * 60)
    print("Network Data Pipeline")
    print("=" * 60)
    
    print("\n[STEP 1] Ingesting data...")
    device_inventory = ingest_device_inventory('data/device_inventory.csv')
    interface_stats = ingest_interface_stats('data/interface_stats.csv')
    syslog = ingest_syslog('data/syslog.jsonl')
    
    print("\n[STEP 2] Applying data quality checks...")
    clean_interface_stats, clean_syslog, invalid_records, _ = apply_dq_checks(
        interface_stats, device_inventory, syslog
    )
    
    if len(invalid_records) > 0:
        invalid_path = 'data/invalid_records.csv'
        invalid_records.to_csv(invalid_path, index=False)
        print(f"DQ Check: Saved {len(invalid_records)} invalid records to {invalid_path}")
    
    print("\n[STEP 3] Transforming and joining datasets...")
    joined_df = transform_and_join(clean_interface_stats, device_inventory, clean_syslog)
    
    os.makedirs('output', exist_ok=True)
    joined_path = 'output/joined_data.csv'
    joined_df.to_csv(joined_path, index=False)
    print(f"Transform: Saved joined data to {joined_path}")
    
    print("\n[STEP 4] Generating analytics outputs...")
    generate_analytics(joined_df)
    
    print("\n" + "=" * 60)
    print("Pipeline completed successfully!")
    print("=" * 60)
    print("\nOutputs:")
    print("  - output/joined_data.csv")
    print("  - output/device_summary.csv")
    print("  - output/top_5_interfaces.csv")
    print("  - output/utilization_chart.png")
    print("  - data/invalid_records.csv")


if __name__ == '__main__':
    main()
