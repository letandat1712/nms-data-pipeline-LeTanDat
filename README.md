# Network Data Pipeline

ETL pipeline for network management data with data quality checks, temporal joins, and analytics outputs.

## Project Structure

```
.
├── data/                          # Input files
│   ├── device_inventory.csv
│   ├── interface_stats.csv
│   ├── syslog.jsonl
│   └── invalid_records.csv        # Generated - quarantined records
├── output/                        # Generated outputs
│   ├── joined_data.csv
│   ├── device_summary.csv
│   ├── top_5_interfaces.csv
│   └── utilization_chart.png
├── pipeline.py                    # Main pipeline
├── pipeline_notebook.ipynb        # Jupyter notebook version
├── test_pipeline.py               # Unit tests
└── requirements.txt
```

## How to Run

### Installation

```bash
# Create virtual environment
python -m venv .venv

# Activate virtual environment
source .venv/bin/activate  # On Linux/Mac
# .venv\Scripts\activate   # On Windows

# Install dependencies
pip install -r requirements.txt
```

### Run Pipeline

```bash
python pipeline.py
```

### Run Jupyter Notebook

```bash
jupyter notebook pipeline_notebook.ipynb
```

Or use VS Code, JupyterLab, or any Jupyter-compatible environment.

### Run Tests

```bash
python test_pipeline.py
```

## Dependencies

- pandas >= 2.0.0
- matplotlib >= 3.7.0

## Approach

### 1. Ingestion
- Read CSV files with pandas
- Parse JSONL syslog manually
- Validate data formats on load

### 2. Data Quality Checks
Four validation rules applied:
1. Device exists in inventory
2. Valid ISO 8601 timestamp format
3. Utilization values between 0-100
4. Oper_status is 1 (up) or 2 (down)

Invalid records quarantined to `invalid_records.csv` with reasons.

### 3. Transform & Join
- Join interface stats with device inventory metadata
- Temporal join with syslog using ±5 minute window
- Multiple syslog matches create multiple output rows
- Records without syslog matches preserved with null values

### 4. Analytics Outputs
- **Device summary**: Aggregated avg/max utilization and error counts per device
- **Top 5 interfaces**: Highest utilization interfaces
- **Visualization**: Line chart of utilization over time for top devices

