# FHIR Healthcare Data Pipeline - SynapX Assessment

## Project Overview

This project implements an end-to-end data pipeline for ingesting, transforming, and modeling **FHIR (Fast Healthcare Interoperability Resources)** healthcare data. The pipeline extracts patient demographics, clinical encounters, medical conditions, and observations from the public FHIR API at [hapi.fhir.org](https://hapi.fhir.org/baseR4), processes them through a medallion architecture (Raw → Bronze → Silver → Gold), and delivers analytics-ready dimensional models and KPI views.

The solution demonstrates production-grade data engineering practices including incremental data loading, schema evolution handling, Slowly Changing Dimension (SCD) Type 2 implementation, and data quality enrichment.

---

## System Architecture

The pipeline follows the **Medallion Architecture** pattern, progressively refining data quality and structure across four layers:

![Job Orchestration Architecture](images/job_orchestration.png)

### Architecture Layers:

* **Raw Layer**: Configuration management and API ingestion landing zone
* **Bronze Layer**: Immutable raw data storage with append-only Delta tables
* **Silver Layer**: Cleaned, flattened, and enriched data ready for analytics
* **Gold Layer**: Dimensional models (SCD Type 2) and fact tables for business intelligence
* **Gold Views**: Aggregated KPI views for dashboard consumption

---

## Key Technologies

* **Databricks**: Unified analytics platform for data engineering and processing
* **PySpark**: Distributed data processing framework for transformations
* **Delta Lake**: ACID-compliant storage layer with time travel and schema evolution
* **Unity Catalog**: Centralized data governance and catalog management
* **FHIR API**: RESTful healthcare data API (HL7 FHIR R4 standard)
* **Python Requests**: HTTP library for API data extraction
* **Databricks Workflows**: Job orchestration and scheduling

---

## Data Pipeline Walkthrough

### 1. Control Table Setup
**Notebook**: `raw/nb_load_control_data.ipynb`

The control table (`catalog_fhir.raw_data.tbl_control`) serves as the configuration hub for the entire pipeline:

* **Purpose**: Centralized configuration for API endpoints, volume paths, and watermark tracking
* **Key Fields**:
  - `api_name`: FHIR resource type (patients, encounters, observations, conditions)
  - `api_base_url`: Base endpoint URL (https://hapi.fhir.org/baseR4)
  - `number_to_records_to_fetch`: Pagination size (500 records/page)
  - `last_watermark_data`: Timestamp of last successful load for incremental processing
  - `volume_path`: Unity Catalog volume location for JSON file storage

**Key Concept**: This metadata-driven approach enables dynamic configuration without code changes.

---

### 2. Raw Layer: API Ingestion
**Notebook**: `raw/nb_load_api_json_data.ipynb`

**What It Does**:
* Fetches healthcare data from the public FHIR API using RESTful requests
* Implements **watermark-based incremental loading** using the `_lastUpdated` FHIR search parameter
* Handles pagination automatically (follows `next` links in API responses)
* Saves complete JSON bundles to Unity Catalog volumes with timestamped filenames
* Updates control table with new watermark after successful ingestion

**Key Technologies**:
* Python `requests` library for HTTP calls
* FHIR search parameters for incremental filtering
* Unity Catalog Volumes for raw file storage
* Automatic retry logic and error handling

**Example Flow**:
```
API Call → Paginate (up to 50 pages) → Consolidate JSON → Save to Volume → Update Watermark
```

---

### 3. Bronze Layer: Raw Data Storage
**Notebook**: `bronze/01_load_bronze_tables.ipynb`

**What It Does**:
* Scans Unity Catalog volumes for new JSON files (compares file timestamps against watermarks)
* Reads multi-line JSON files and explodes nested `entry` arrays
* Appends raw data to Delta tables with schema merging enabled
* Adds `ingestion_timestamp` for data lineage tracking
* Creates separate bronze tables for each FHIR resource type:
  - `catalog_fhir.bronze.tbl_patient_br`
  - `catalog_fhir.bronze.tbl_encounter_br`
  - `catalog_fhir.bronze.tbl_condition_br`
  - `catalog_fhir.bronze.tbl_observation_br`

**Key Concept**: Bronze tables preserve the raw nested JSON structure for reprocessing and audit trails.

**Delta Lake Features**:
* Append-only writes for immutability
* Schema evolution to handle API changes
* Time travel for historical data recovery

---

### 4. Silver Layer: Data Flattening & Enrichment
**Notebook**: `silver/02_load_silver_tables.ipynb`

**What It Does**:
* Flattens deeply nested JSON structures into tabular format
* Extracts nested arrays (names, addresses, telecoms, identifiers)
* Applies data quality rules:
  - Standardizes date formats
  - Handles null values and missing fields
  - Deduplicates records
* Enriches data with derived attributes
* Creates silver tables:
  - `catalog_fhir.silver.tbl_patient_slv`
  - `catalog_fhir.silver.tbl_encounter_slv`
  - `catalog_fhir.silver.tbl_condition_slv`
  - `catalog_fhir.silver.tbl_observation_slv`

**Key Technologies**:
* PySpark's `explode()` for array flattening
* `struct` field navigation for nested objects
* Window functions for deduplication

**Example Transformation**:
```
Raw JSON: entry.resource.name[0].given → Flattened: name_given (STRING)
```

---

### 5. Gold Layer: Dimensional Modeling

#### 5.1 Patient Dimension (SCD Type 2)
**Notebook**: `gold/gold_patient_data_load.ipynb`

**What It Does**:
* Implements **Slowly Changing Dimension Type 2** logic for historical tracking
* Maintains patient demographics with full history preservation
* Distinguishes between:
  - **SCD-1 Attributes** (updated in place): birth_date, gender, deceased status
  - **SCD-2 Attributes** (versioned): name, address, phone, marital status
* Uses surrogate key (`patient_sk`) for dimensional modeling
* Tracks effective dates (`effective_start_date`, `effective_end_date`) and `is_current` flag
* Calculates derived attributes: age, age_band, days_since_last_encounter

**Four-Stage SCD Process**:
1. **Source Preparation**: Deduplicate silver data (one row per patient)
2. **Expire Changed Versions**: Set `is_current = FALSE` for rows with changed SCD-2 attributes
3. **Insert New Versions**: Add new rows for changed patients + brand new patients
4. **Update SCD-1 Attributes**: Refresh fixed demographics on current rows

**Key Concept**: This approach enables point-in-time analysis (e.g., "What was the patient's address on 2025-01-15?").

---

#### 5.2 Encounter Fact Table
**Notebook**: `gold/gold_encounter_data_load.ipynb`

**What It Does**:
* Creates transactional fact table for clinical encounters
* Joins to patient dimension using surrogate keys
* Captures encounter details: status, class, type, period, service provider
* Tracks encounter duration and timestamps

![Encounter Fact Table](images/fact_encounter.png)

**Fact Table**: `catalog_fhir.gold.fact_encounters`

**Key Measures**:
* Encounter duration (minutes/hours)
* Patient age at encounter
* Service provider assignments

---

#### 5.3 Condition Fact Table
**Notebook**: `gold/gold_condition_data_load.ipynb`

**What It Does**:
* Tracks diagnosed medical conditions (diagnoses, problems, health concerns)
* Links conditions to patients and encounters
* Captures clinical coding (ICD-10, SNOMED CT)
* Monitors condition lifecycle: onset date, abatement date, clinical status

![Condition Fact Table](images/fact_condition.png)

**Fact Table**: `catalog_fhir.gold.fact_conditions`

**Key Dimensions**:
* Condition severity
* Verification status
* Clinical status (active, resolved, recurrence)

---

#### 5.4 Observation Fact Table
**Notebook**: `gold/gold_observation_data_load.ipynb`

**What It Does**:
* Stores clinical observations and measurements (vitals, lab results, assessments)
* Captures structured data: value, unit, reference ranges
* Links to patient and encounter contexts
* Handles various observation types: quantity, code, string, boolean

![Observation Fact Table](images/fact_observation.png)

**Fact Table**: `catalog_fhir.gold.fact_observations`

**Key Measures**:
* Vital signs (blood pressure, heart rate, temperature)
* Lab values with reference ranges
* Interpretation codes (normal, abnormal, critical)

---

### 6. Gold Views: KPI Analytics
**Notebook**: `gold/gold_views.ipynb`

**What It Does**:
* Creates pre-aggregated views for dashboard consumption
* Calculates key performance indicators:
  - Patient demographics distribution (age bands, gender)
  - Encounter volume trends (daily, weekly, monthly)
  - Top diagnosed conditions by frequency
  - Average encounter duration by type
  - Patient activity metrics (active vs. inactive)
  - Observation value distributions

**Example Views**:
* `v_patient_demographics_summary`
* `v_encounter_volume_by_month`
* `v_top_conditions_by_count`
* `v_observation_value_ranges`

**Key Concept**: Views provide optimized, pre-joined datasets for BI tools like Tableau, Power BI, or Databricks SQL dashboards.

---

## Data Lineage

```
FHIR API (hapi.fhir.org)
    ↓
[RAW] JSON Files in Unity Catalog Volumes
    ↓
[BRONZE] Raw Delta Tables (nested JSON preserved)
    ↓
[SILVER] Flattened & Enriched Delta Tables
    ↓
[GOLD] Dimensional Models + Fact Tables
    ↓
[GOLD VIEWS] Aggregated KPI Views
    ↓
BI Dashboards & Analytics
```

---

## Key Design Patterns

1. **Metadata-Driven Configuration**: Control table eliminates hardcoded values
2. **Incremental Processing**: Watermark-based loading reduces data transfer and processing time
3. **Idempotent Pipelines**: Safe to re-run without duplicating data
4. **Schema Evolution**: Automatic handling of API schema changes via Delta Lake
5. **Historical Preservation**: SCD Type 2 enables temporal analysis
6. **Separation of Concerns**: Each layer has a distinct purpose (raw storage → transformation → analytics)

---

## Running the Pipeline

**Execution Order**:
1. `raw/nb_load_control_data.ipynb` (one-time setup)
2. `raw/nb_load_api_json_data.ipynb`
3. `bronze/01_load_bronze_tables.ipynb`
4. `silver/02_load_silver_tables.ipynb`
5. `gold/gold_patient_data_load.ipynb`
6. `gold/gold_encounter_data_load.ipynb`
7. `gold/gold_condition_data_load.ipynb`
8. `gold/gold_observation_data_load.ipynb`
9. `gold/gold_views.ipynb`

**Orchestration**: Can be scheduled via Databricks Workflows for automated daily/hourly runs.

---

## Project Structure

```
synapx_assessment/
├── raw/
│   ├── nb_load_control_data.ipynb
│   └── nb_load_api_json_data.ipynb
├── bronze/
│   └── 01_load_bronze_tables.ipynb
├── silver/
│   └── 02_load_silver_tables.ipynb
├── gold/
│   ├── gold_patient_data_load.ipynb
│   ├── gold_encounter_data_load.ipynb
│   ├── gold_condition_data_load.ipynb
│   ├── gold_observation_data_load.ipynb
│   └── gold_views.ipynb
├── images/
│   ├── job_orchestration.png
│   ├── fact_encounter.png
│   ├── fact_condition.png
│   └── fact_observation.png
└── README.md
```

---

## Author

**Shreyansh Singh**  
*Data Engineering Assessment - SynapX*