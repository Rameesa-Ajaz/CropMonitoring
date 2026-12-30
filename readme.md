# Scalable District-Scale Crop Monitoring Pipeline on a Hybrid Cluster (CS-601 CCP)

## Overview
This project implements a parallel and distributed crop monitoring pipeline for all **11 districts of South Punjab** using synthetic Sentinel-2-style multi-band imagery. It covers cloud masking, NDVI computation, per-field zonal statistics, crop stress anomaly alerts, an analytical performance model, checkpoint/re-execution fault tolerance, verification against a serial baseline, and a replicated FastAPI service.

## How to Run

### 1. Install Dependencies
```bash
pip install -r requirements.txt