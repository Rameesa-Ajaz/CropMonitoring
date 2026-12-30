import time
from typing import Dict, List
import numpy as np
from config import DEFAULT_CONFIG, PipelineConfig, SOUTH_PUNJAB_DISTRICTS
from data_generator import generate_all_districts


def process_single_tile(tile: Dict, cfg: PipelineConfig) -> Dict:
    red = tile["red"]
    nir = tile["nir"]
    cloud_mask = tile["cloud_mask"]
    field_mask = tile["field_mask"]

    cloud_fraction = float(np.mean(cloud_mask))
    valid_mask = ~cloud_mask

    denom = nir + red
    ndvi = np.where(denom > 1e-6, (nir - red) / np.maximum(denom, 1e-6), 0.0)
    ndvi = np.clip(ndvi, -1.0, 1.0)

    valid_ndvi = ndvi[valid_mask]
    mean_ndvi = float(np.mean(valid_ndvi)) if valid_ndvi.size > 0 else 0.0

    field_stats: List[Dict] = []
    alerts: List[Dict] = []

    for fid in range(1, cfg.num_fields_per_tile + 1):
        f_valid = (field_mask == fid) & valid_mask
        if np.any(f_valid):
            f_mean = float(np.mean(ndvi[f_valid]))
            f_min = float(np.min(ndvi[f_valid]))
            f_count = int(np.sum(f_valid))
        else:
            f_mean = 0.0
            f_min = 0.0
            f_count = 0

        field_stats.append(
            {
                "field_id": fid,
                "valid_pixels": f_count,
                "mean_ndvi": round(f_mean, 5),
                "min_ndvi": round(f_min, 5),
            }
        )

        if f_count > 0 and f_mean < cfg.ndvi_stress_threshold and cloud_fraction <= cfg.cloud_max_fraction:
            alerts.append(
                {
                    "district": tile["district"],
                    "tile_id": tile["tile_id"],
                    "field_id": fid,
                    "mean_ndvi": round(f_mean, 5),
                    "severity": "HIGH" if f_mean < 0.22 else "MODERATE",
                }
            )

    return {
        "task_id": tile["task_id"],
        "district": tile["district"],
        "tile_id": tile["tile_id"],
        "cloud_fraction": round(cloud_fraction, 5),
        "mean_ndvi": round(mean_ndvi, 5),
        "field_stats": field_stats,
        "alerts": alerts,
    }


def run_serial_pipeline(
    dataset: Dict[str, List[Dict]] = None,
    cfg: PipelineConfig = DEFAULT_CONFIG,
) -> Dict:
    start = time.perf_counter()
    if dataset is None:
        dataset = generate_all_districts(cfg, SOUTH_PUNJAB_DISTRICTS)

    district_summaries: Dict[str, Dict] = {}
    all_alerts: List[Dict] = []
    all_tile_results: List[Dict] = []

    for district in SOUTH_PUNJAB_DISTRICTS:
        tiles = dataset[district]
        tile_res = [process_single_tile(t, cfg) for t in tiles]
        all_tile_results.extend(tile_res)

        d_alerts = [a for r in tile_res for a in r["alerts"]]
        all_alerts.extend(d_alerts)

        avg_ndvi = float(np.mean([r["mean_ndvi"] for r in tile_res])) if tile_res else 0.0
        avg_cloud = float(np.mean([r["cloud_fraction"] for r in tile_res])) if tile_res else 0.0

        district_summaries[district] = {
            "district": district,
            "tiles_processed": len(tile_res),
            "avg_ndvi": round(avg_ndvi, 5),
            "avg_cloud_fraction": round(avg_cloud, 5),
            "alert_count": len(d_alerts),
        }

    elapsed = time.perf_counter() - start
    return {
        "mode": "serial",
        "elapsed_sec": round(elapsed, 4),
        "district_summaries": district_summaries,
        "alerts": all_alerts,
        "tile_results": all_tile_results,
    }


if __name__ == "__main__":
    res = run_serial_pipeline()
    print(f"[SERIAL] Completed in {res['elapsed_sec']}s | Total alerts: {len(res['alerts'])}")