import math
from typing import Dict, List
import pandas as pd
from config import DEFAULT_CONFIG, DISTRICT_AREA_HA, PipelineConfig


def predict_runtime_and_cost(
    num_nodes: int,
    cores_per_node: int,
    total_tiles: int,
    serial_sec_per_tile: float,
    parallel_fraction: float = 0.94,
    comm_overhead_per_node_sec: float = 0.08,
    cfg: PipelineConfig = DEFAULT_CONFIG,
) -> Dict:
    """
    Analytical performance model based on Amdahl's Law + communication/I/O overhead.
    """
    total_workers = max(1, num_nodes * cores_per_node)
    t_serial_total = total_tiles * serial_sec_per_tile

    # Amdahl's law speedup
    speedup = 1.0 / ((1.0 - parallel_fraction) + (parallel_fraction / total_workers))
    comm_overhead = comm_overhead_per_node_sec * math.log2(max(2, num_nodes + 1))

    predicted_sec = (t_serial_total / speedup) + comm_overhead
    predicted_hours = predicted_sec / 3600.0
    cluster_cost_usd = num_nodes * predicted_hours * cfg.node_cost_per_hour

    efficiency = speedup / total_workers
    return {
        "nodes": num_nodes,
        "total_workers": total_workers,
        "total_tiles": total_tiles,
        "serial_est_sec": round(t_serial_total, 2),
        "predicted_sec": round(predicted_sec, 2),
        "speedup": round(speedup, 2),
        "parallel_efficiency": round(efficiency, 4),
        "est_cost_usd": round(cluster_cost_usd, 4),
    }


def south_punjab_season_projection(
    passes_per_season: int = 24,  # ~every 15 days across crop season
    hectares_per_tile: int = 2500,
    serial_sec_per_tile: float = 0.02,
    num_nodes: int = 4,
    cores_per_node: int = 8,
) -> pd.DataFrame:
    rows: List[Dict] = []
    for district, area_ha in DISTRICT_AREA_HA.items():
        tiles_per_pass = max(1, math.ceil(area_ha / hectares_per_tile))
        season_tiles = tiles_per_pass * passes_per_season
        perf = predict_runtime_and_cost(
            num_nodes=num_nodes,
            cores_per_node=cores_per_node,
            total_tiles=season_tiles,
            serial_sec_per_tile=serial_sec_per_tile,
        )
        rows.append(
            {
                "district": district,
                "area_ha": area_ha,
                "season_tiles": season_tiles,
                "predicted_sec": perf["predicted_sec"],
                "est_cost_usd": perf["est_cost_usd"],
            }
        )
    return pd.DataFrame(rows)


if __name__ == "__main__":
    print("--- Strong Scaling Table (Fixed 1,760 tiles) ---")
    for n in [1, 2, 4, 8]:
        print(predict_runtime_and_cost(num_nodes=n, cores_per_node=4, total_tiles=1760, serial_sec_per_tile=0.015))

    print("\n--- Full South Punjab Season Projection ---")
    df = south_punjab_season_projection()
    print(df.to_string(index=False))
    print(f"Total Season Tiles: {df['season_tiles'].sum():,}")
    print(f"Total Predicted Runtime (4 nodes x 8 cores): {df['predicted_sec'].sum():.2f}s")
    print(f"Total Estimated Cost: ${df['est_cost_usd'].sum():.4f}")