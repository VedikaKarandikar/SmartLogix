# SmartLogix — End-to-End Logistics & Supply Chain Lakehouse

An end-to-end production data engineering pipeline built on **Databricks** using **Unity Catalog**, **Delta Lake**, **Auto Loader**, and **Lakeflow Jobs**. SmartLogix unifies batch e-commerce orders (~1.55M rows across 9 datasets), simulated IoT fleet GPS telemetry, external weather API feeds, and warehouse inventory Change Data Capture (CDC) into a governed Star Schema powering an executive operations dashboard.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources
        A[Olist CSVs<br/>9 Datasets / 1.55M Rows]
        B[Fleet GPS Telemetry<br/>Simulated JSON Events]
        C[External Weather API<br/>REST Endpoint]
        D[Warehouse Inventory<br/>CDC Updates]
    end

    subgraph Bronze["Bronze Layer (Raw)"]
        A -->|COPY INTO| B1[(bronze.olist_*)]
        B -->|Landing Volume| B2[/landing_gps/]
        C -->|Retry & Fallback| B3[(bronze.weather)]
        D -->|MERGE INTO| B4[(bronze.inventory)]
    end

    subgraph Silver["Silver Layer (Cleaned & Conformed)"]
        B1 -->|Cast, Clean, Dedupe| S1[(silver.olist_*)]
        B2 -->|Auto Loader cloudFiles| S2[(silver.gps_telemetry)]
    end

    subgraph Quality["Data Quality Gate"]
        S1 --> DQ{04_data_quality}
        S2 --> DQ
        B3 --> DQ
        B4 --> DQ
        DQ -->|Invalid Rows| Q[(workspace.quarantine)]
        DQ -->|Metrics| DQS[(dq_summary)]
    end

    subgraph Gold["Gold Layer (Star Schema & BI)"]
        DQ -->|All Succeeded| G1[(dim_customers SCD2<br/>dim_sellers / dim_products)]
        G1 --> G2[(fact_deliveries<br/>fact_route_performance<br/>live_fleet_status)]
        G2 --> BI[Operations & Supply Chain<br/>4-Chart BI Dashboard]
    end
