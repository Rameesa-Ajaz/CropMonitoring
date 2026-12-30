# Scalable District-Scale Crop Monitoring Pipeline on a Hybrid Cluster

**Course:** CS-601 Parallel & Distributed Computing — Complex Computing Problem (CCP)  
**Institution:** MNS University of Agriculture, Multan — Faculty of Computing (Department of AI & Data Science)  
**Semester:** 7th Semester (BS Data Science, 2023–2027)

---

## 📌 Project Overview

This project implements a scalable, fault-tolerant, hybrid parallel and distributed crop monitoring pipeline designed for all **11 districts of South Punjab** (*Multan, Bahawalpur, Rahim Yar Khan, Lodhran, Vehari, Khanewal, Muzaffargarh, Dera Ghazi Khan, Rajanpur, Layyah, and Bahawalnagar*) covering approximately **9.96 million hectares**.

Using synthetic **Sentinel-2-style multi-band satellite imagery** (`Red`, `NIR`, `Cloud Mask`, `Field Polygon IDs`), the system executes:
1. Spatial tiling and multi-band raster generation.
2. Pixel-level cloud masking and cloud-fraction filtering.
3. Normalized Difference Vegetation Index (NDVI) computation:  
   $$\text{NDVI} = \frac{\text{NIR} - \text{Red}}{\text{NIR} + \text{Red}}, \quad \text{clipped to } [-1.0, 1.0]$$
4. Per-field zonal statistics and crop-stress anomaly alerts (`MODERATE` if $\text{NDVI} < 0.35$, `HIGH` if $\text{NDVI} < 0.22$, suppressed if cloud cover $> 70\%$).
5. Analytical performance modeling (strong scaling & full-province seasonal cost prediction).
6. Atomic task-level checkpointing and automatic batch re-execution for fault tolerance.
7. Horizontally replicated FastAPI REST web service with concurrent load testing.

---

## 🏗️ System Architecture (Hybrid Two-Tier Parallelism)

The pipeline combines two parallel programming models to balance distributed cluster scalability with multi-core CPU efficiency:

* **Tier 1 — Distributed-Memory Partitioning (`mpi4py`):**  
  Districts are distributed across MPI ranks using modulo partitioning (`district_index % P == rank`). Each node processes its assigned districts independently with zero mid-compute communication, followed by a single `MPI.gather` collective reduction at Rank 0. On single-machine environments without an MPI runtime, the pipeline automatically falls back to local multi-core scheduling.
* **Tier 2 — Shared-Memory Intra-Node Parallelism (`ProcessPoolExecutor` + Vectorized NumPy):**  
  Within each node, tiles are dispatched in batches across separate OS processes to bypass Python's GIL while running pixel-level masking and NDVI kernels in C-backed vectorized NumPy.
* **Fault Tolerance (`checkpoint_manager.py`):**  
  Completed tile results are atomically persisted as JSON files (`<District>__tile_<id>.json`) using a write-to-`.tmp` and `os.replace()` strategy. Failed worker batches are caught, re-queued, and re-executed up to 3 retries without losing prior work.

---

## 📂 Project Structure

```text
south_punjab_crop_ccp/
├── config.py                # District list, hectare areas, thresholds, cost parameters
├── data_generator.py        # Synthetic Sentinel-2 multi-band tile generator
├── serial_pipeline.py       # Sequential reference baseline implementation
├── checkpoint_manager.py    # Atomic JSON checkpointing for fault tolerance
├── hybrid_pipeline.py       # Hybrid MPI + ProcessPoolExecutor pipeline with retry logic
├── verify.py                # Equivalence verification harness (Serial vs. Hybrid)
├── performance_model.py     # Amdahl + communication model & season cost projection
├── web_service.py           # Stateless replicated FastAPI results service
├── load_test.py             # Concurrent HTTP load tester (RPS, Avg, P95 latency)
├── requirements.txt         # Python package dependencies
├── README.md                # Project documentation
├── checkpoints/             # (Generated) Per-task JSON checkpoints
└── outputs/                 # (Generated) Aggregated latest_results.json
