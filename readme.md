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
```

---

## ⚙️ Installation & Setup

### 1. Clone the Repository
```bash
git clone https://github.com/<your-username>/south-punjab-crop-monitoring-ccp.git
cd south-punjab-crop-monitoring-ccp
```

### 2. Create & Activate a Virtual Environment (Recommended)
* **Windows (PowerShell):**
  ```powershell
  python -m venv .venv
  .\.venv\Scripts\Activate.ps1
  ```
* **Linux / macOS / WSL:**
  ```bash
  python3 -m venv .venv
  source .venv/bin/activate
  ```

### 3. Install Dependencies
```bash
pip install -r requirements.txt
```
*(Optional for Linux/WSL/Cluster with MPI installed)*:
```bash
pip install mpi4py
```

---

## 🚀 How to Run

Follow these steps in order to test, verify, benchmark, and serve the pipeline:

### Step 1: Run Serial Baseline Only (Optional)
```bash
python serial_pipeline.py
```

### Step 2: Verify Correctness Against Serial Reference
Ensures numerical equivalence (NDVI tolerance $\le 10^{-4}$ and exact alert count match) between `serial_pipeline.py` and `hybrid_pipeline.py`:
```bash
python verify.py
```

### Step 3: Run Hybrid Pipeline (With Fault-Tolerance Demo)
Processes all 11 districts, injects a simulated worker crash on `Multan::tile_1`, automatically recovers via retry, writes task checkpoints to `checkpoints/`, and saves aggregated results to `outputs/latest_results.json`:

* **Single-machine / fallback mode:**
  ```bash
  python hybrid_pipeline.py
  ```
* **Multi-node MPI mode (4 ranks):**
  ```bash
  mpirun -np 4 python hybrid_pipeline.py
  ```

### Step 4: Run Analytical Performance & Season Cost Model
Outputs the strong scaling table (1, 2, 4, 8 nodes) and the full South Punjab seasonal runtime and cluster cost projection (~95,640 tiles across 24 passes):
```bash
python performance_model.py
```

### Step 5: Run Replicated Web Service & Load Test
Open **3 separate terminals** inside the project folder to start two API replicas and run the load test:

* **Terminal 1 (Replica 1 — Port 8001):**
  * Windows PowerShell:
    ```powershell
    $env:INSTANCE_ID="replica-1"; uvicorn web_service:app --port 8001
    ```
  * Linux / macOS / Bash:
    ```bash
    INSTANCE_ID=replica-1 uvicorn web_service:app --port 8001
    ```

* **Terminal 2 (Replica 2 — Port 8002):**
  * Windows PowerShell:
    ```powershell
    $env:INSTANCE_ID="replica-2"; uvicorn web_service:app --port 8002
    ```
  * Linux / macOS / Bash:
    ```bash
    INSTANCE_ID=replica-2 uvicorn web_service:app --port 8002
    ```

* **Terminal 3 (Run Concurrent Load Test):**
  ```bash
  python load_test.py
  ```

* **Open API Docs in Browser:** `http://127.0.0.1:8001/docs`
---

## 🌐 REST API Endpoints

Once a replica is running, interactive Swagger documentation is available at `http://127.0.0.1:8001/docs`.

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Health check returning active `replica` instance ID |
| `GET` | `/districts` | Aggregated NDVI, cloud fraction, and alert count for all 11 districts |
| `GET` | `/districts/{district_name}` | Detailed summary and field-level alerts for a specific district |
| `GET` | `/alerts?severity=HIGH` | List all crop stress alerts (optional filter: `MODERATE` or `HIGH`) |
| `POST` | `/pipeline/run?workers=2` | Trigger a fresh hybrid pipeline execution |

---

## 📊 Performance Model Summary (Strong Scaling)

Fixed workload of **1,760 tiles** ($t_{\text{tile}} = 0.015\text{ s}$, $T_{\text{serial}} = 26.40\text{ s}$, $f_p = 0.94$):

| Nodes ($N$) | Total Workers | Serial Est. (s) | Predicted (s) | Speedup | Efficiency | Est. Cost (USD) |
| :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| 1 | 4 | 26.40 | 7.87 | 3.39x | 84.75% | $0.0019 |
| 2 | 8 | 26.40 | 4.82 | 5.63x | 70.42% | $0.0023 |
| **4** | **16** | **26.40** | **3.31** | **8.42x** | **52.63%** | **$0.0031** |
| 8 | 32 | 26.40 | 2.57 | 11.19x | 34.97% | $0.0049 |

---


## 📄 Ethics, Sustainability & Future Work
* **Agricultural Safety:** Cloud-cover suppression ($\le 70\%$) and dual-tier alert severity (`MODERATE` / `HIGH`) reduce false stress alerts and prevent unnecessary fertilizer or pesticide application.
* **Energy Efficiency:** Operating at the 4-node scaling knee point minimizes wasted cluster compute hours.
* **Future Work:** Ingest real Copernicus Sentinel-2 GeoTIFF imagery via Rasterio, accelerate NDVI kernels on GPUs using CuPy/CUDA, and deploy containerized API replicas behind an NGINX load balancer.
