# Log Processor

Data transformation and ETL pipeline for processing event logs from business process management systems.

## Context

This project was developed to extract and transform event data from a **BPM (Business Process Management) system** for process mining analysis. The BPM platform manages workflow cases through various stages, and this pipeline converts the raw operational data into a format suitable for process mining tools.

### The Challenge

BPM systems typically store data in a normalized, operational format optimized for workflow execution - not for analysis. To perform process mining, we need:
- **Event logs**: A sequence of timestamped events per case
- **Case attributes**: Metadata about each case for filtering and segmentation

The source system provides three separate data tables that must be joined and transformed into this format.

### Purpose

This ETL pipeline:
1. **Extracts** data from BPM REST APIs (process instances, activities, case attributes)
2. **Transforms** operational records into event log format (one row per event)
3. **Loads** the processed data to a process mining platform via API

### Use Case

The pipeline was used to analyze a case management workflow where:
- Cases go through multiple stages (draft, review, approval, etc.)
- Each stage has start/end timestamps and assignees
- Cases have 100+ attributes for categorization and filtering
- The goal was to identify bottlenecks, variants, and optimization opportunities

## Overview

This module handles the extraction, transformation, and loading (ETL) of event logs:
- Fetch data from REST APIs
- Transform and clean event logs
- Merge process instances, activities, and case attributes
- Upload processed data back via API

## Features

- **API Integration**: Connect to process management REST endpoints
- **Data Transformation**: Clean, merge, and restructure event logs
- **Event Processing**: Handle various event types (creation, assignment, completion)
- **Batch Processing**: Process large datasets efficiently

## Files

```
log-processor/
├── dataTransformation2022-Deployment_PROD.ipynb  # Production ETL notebook
├── dataTransformation2022-Deployment_TEST.ipynb  # Test/development version
├── environment.txt                                # Conda environment spec
├── command pyinstaller.txt                        # Build command for executable
└── _files/                                        # Configuration (not tracked)
    ├── credentials-*.json                         # API credentials
    └── server_endpoint.json                       # API endpoint config
```

## Setup

### 1. Configure Credentials

Create the following files in `_files/`:

**credentials-client.json**
```json
{
  "username": "your_username",
  "password": "your_password"
}
```

**server_endpoint.json**
```json
{
  "endpoint": "https://your-api-endpoint.com"
}
```

### 2. Install Dependencies

```bash
conda create --name log-processor python=3.8
conda activate log-processor
pip install pandas numpy requests process_mining_api
```

## Usage

### Run ETL Pipeline

```bash
jupyter notebook dataTransformation2022-Deployment_PROD.ipynb
```

### Key Functions

| Function | Description |
|----------|-------------|
| `readCSV()` | Load event log data from CSV files |
| `createDataFrame_start_end()` | Create start/end event pairs |
| `eraseOldCSV_concatDataFrame_createCSV()` | Manage incremental data updates |
| `replace_log()` | Upload processed log via API |
| `share_log_()` | Share log with specified users |
| `get_log_id_()` | Retrieve log ID by name |

### Event Processing Functions

- `funEvtVorbPlan()` - Process planning events
- `funEvtEntwurf()` - Process draft events
- Additional event handlers for various workflow stages

## Data Flow

### High-Level Pipeline

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│   REST API      │     │   Transform &   │     │   REST API      │
│   (Source)      │────▶│   Process       │────▶│   (Target)      │
└─────────────────┘     └─────────────────┘     └─────────────────┘
```

### Data Sources & Transformation

The pipeline processes three main data sources from the BPM system:

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           DATA SOURCES                                   │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────────────────┐    │
│  │  ProcInst    │   │   ActInst    │   │          ASS             │    │
│  │  (Process    │   │  (Activity   │   │   (Case Attributes /     │    │
│  │  Instances)  │   │  Instances)  │   │    Master Data)          │    │
│  └──────┬───────┘   └──────┬───────┘   └────────────┬─────────────┘    │
│         │                  │                        │                   │
│         ▼                  ▼                        ▼                   │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────────────────┐    │
│  │ • PROC_INST_ │   │ • ACT_INST_  │   │ • MNR (Case ID)          │    │
│  │   ID_        │   │   ID_        │   │ • Status fields          │    │
│  │ • BUSINESS_  │   │ • ACT_NAME_  │   │ • Category fields        │    │
│  │   KEY_       │   │ • START_TIME │   │ • Date fields            │    │
│  │ • START_TIME │   │ • END_TIME_  │   │ • 100+ attribute cols    │    │
│  │ • END_TIME_  │   │ • ASSIGNEE_  │   │                          │    │
│  └──────┬───────┘   └──────┬───────┘   └────────────┬─────────────┘    │
│         │                  │                        │                   │
└─────────┼──────────────────┼────────────────────────┼───────────────────┘
          │                  │                        │
          ▼                  ▼                        ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                         TRANSFORMATION                                   │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│   1. EXTRACT & DEDUPLICATE                                              │
│      ┌────────────────────────────────────────────────────────────┐     │
│      │ • Fetch data via REST API (paginated)                      │     │
│      │ • Read existing CSV files (incremental updates)            │     │
│      │ • Concatenate & remove duplicates                          │     │
│      └────────────────────────────────────────────────────────────┘     │
│                                                                          │
│   2. CREATE START/END EVENTS                                            │
│      ┌────────────────────────────────────────────────────────────┐     │
│      │ ProcInst/ActInst → Split into separate start & end events  │     │
│      │                                                             │     │
│      │   Original:  [ID, START_TIME, END_TIME, ...]               │     │
│      │                        ↓                                    │     │
│      │   Result:    [ID, START_TIME, "Activity_start"]            │     │
│      │              [ID, END_TIME, "Activity_end"]                │     │
│      └────────────────────────────────────────────────────────────┘     │
│                                                                          │
│   3. PROCESS EVENTS BY TYPE                                             │
│      ┌────────────────────────────────────────────────────────────┐     │
│      │ Event handlers for different workflow stages:              │     │
│      │ • funEvtVorbPlan() - Planning events                       │     │
│      │ • funEvtEntwurf()  - Draft events                          │     │
│      │ • funEvt*()        - Other workflow events                 │     │
│      └────────────────────────────────────────────────────────────┘     │
│                                                                          │
│   4. JOIN WITH CASE ATTRIBUTES                                          │
│      ┌────────────────────────────────────────────────────────────┐     │
│      │ Event Log  ◀──── JOIN on BUSINESS_KEY_ / MNR ────▶  ASS    │     │
│      └────────────────────────────────────────────────────────────┘     │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                            OUTPUT                                        │
├─────────────────────────────────────────────────────────────────────────┤
│                                                                          │
│   ┌─────────────────────────────────────────────────────────────────┐   │
│   │                      EVENT LOG (df_log)                         │   │
│   ├─────────────────────────────────────────────────────────────────┤   │
│   │  Case_ID  │  Action          │  Timestamp           │  ...      │   │
│   │───────────┼──────────────────┼──────────────────────┼───────────│   │
│   │  MNR_001  │  Case_created    │  2022-01-15 09:00:00 │  ...      │   │
│   │  MNR_001  │  Draft_start     │  2022-01-15 10:30:00 │  ...      │   │
│   │  MNR_001  │  Draft_end       │  2022-01-16 14:00:00 │  ...      │   │
│   │  MNR_001  │  Review_start    │  2022-01-16 14:15:00 │  ...      │   │
│   │  ...      │  ...             │  ...                 │  ...      │   │
│   └─────────────────────────────────────────────────────────────────┘   │
│                                                                          │
│   ┌─────────────────────────────────────────────────────────────────┐   │
│   │                   CASE ATTRIBUTES (df_attr)                     │   │
│   ├─────────────────────────────────────────────────────────────────┤   │
│   │  Case_ID  │  Status  │  Category  │  Priority  │  ...          │   │
│   │───────────┼──────────┼────────────┼────────────┼────────────────│   │
│   │  MNR_001  │  Closed  │  Type_A    │  High      │  ...          │   │
│   │  MNR_002  │  Open    │  Type_B    │  Medium    │  ...          │   │
│   └─────────────────────────────────────────────────────────────────┘   │
│                                                                          │
│                                    │                                     │
│                                    ▼                                     │
│                         ┌──────────────────┐                            │
│                         │  Upload via API  │                            │
│                         │  replace_log()   │                            │
│                         └──────────────────┘                            │
│                                                                          │
└─────────────────────────────────────────────────────────────────────────┘
```

### Data Source Details

| Source | Description | Key Fields |
|--------|-------------|------------|
| **ProcInst** | Process instances - one record per case | `PROC_INST_ID_`, `BUSINESS_KEY_`, `START_TIME_`, `END_TIME_` |
| **ActInst** | Activity instances - one record per activity | `ACT_INST_ID_`, `ACT_NAME_`, `START_TIME_`, `END_TIME_`, `ASSIGNEE_` |
| **ASS** | Case attributes / master data | `MNR` (case ID), status fields, categories, dates, 100+ attributes |

### Transformation Steps

1. **Extract**: Fetch data from REST APIs with pagination
2. **Deduplicate**: Remove duplicate records from incremental loads
3. **Split Events**: Convert start/end timestamps into separate event records
4. **Process Events**: Apply business logic per event type
5. **Join**: Merge event log with case attributes on case ID
6. **Upload**: Send final event log + attributes to process mining platform

## Build Standalone Executable

To create a standalone executable (Windows):

```bash
pyinstaller.exe --onefile --icon=_files/app-icon.ico dataTransformation2022-Deployment_PROD.py
```

## Configuration

### Date Range

Modify the start date in the notebook to control the data extraction window.

### Event Types

The pipeline processes various event types. Add or modify event handlers to support additional workflow events.

## Dependencies

- pandas
- numpy
- requests
- process_mining_api (for API integration)
- tkinter (GUI components)
