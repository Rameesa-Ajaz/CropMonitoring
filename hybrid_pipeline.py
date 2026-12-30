import json
import os
import time
from concurrent.futures import ProcessPoolExecutor
from typing import Dict, List, Optional
import numpy as np

from checkpoint_manager import CheckpointManager
from config import DEFAULT_CONFIG, PipelineConfig, SOUTH_PUNJAB_DISTRICTS
from data_generator import generate_district_tiles
from serial_pipeline import process_single_tile

try:
    from mpi4py import MPI  # type: ignore

    HAS_MPI = True
except ImportError:
    MPI = None
    HAS_MPI = False


def _process_tile_with_fault_injection(
    args: tuple,
) -> Dict:
    tile, cfg_dict, fail_once_task_id, attempt = args
    cfg = PipelineConfig(**cfg_dict)
    if fail_once_task_id is not None and tile["task_id"] == fail_once_task_id and attempt == 0:
        raise RuntimeError(f"Simulated worker crash on {tile['task_id']}")
    return process_single_tile(tile, cfg)


def process_tiles_on_node(
    tiles: List[Dict],
    cfg: PipelineConfig,
    node_workers: int = 2,
    simulate_failure_task_id: Optional[str] = None,
) -> List[Dict]:
    """
    Node-level parallel execution (ProcessPoolExecutor) with task re-execution
    and checkpointing.
    """
    ckpt = CheckpointManager(cfg.checkpoint_dir)
    cfg_dict = {
        "tile_size": cfg.tile_size,
        "tiles_per_district": cfg.tiles_per_district,
        "num_fields_per_tile": cfg.num_fields_per_tile,
        "ndvi_stress_threshold": cfg.ndvi_stress_threshold,
        "cloud_max_fraction": cfg.cloud_max_fraction,
        "checkpoint_dir": cfg.checkpoint_dir,
        "output_dir": cfg.output_dir,
        "node_cost_per_hour": cfg.node_cost_per_hour,
        "gpu_hour_cost": cfg.gpu_hour_cost,
    }

    results: List[Dict] = []
    pending_tiles: List[Dict] = []

    for t in tiles:
        cached = ckpt.load_task(t["task_id"])
        if cached is not None:
            results.append(cached)
        else:
            pending_tiles.append(t)

    if pending_tiles:
        attempts = {t["task_id"]: 0 for t in pending_tiles}
        queue = list(pending_tiles)

        while queue:
            batch = queue[: max(1, node_workers)]
            queue = queue[max(1, node_workers) :]

            tasks_args = [
                (t, cfg_dict, simulate_failure_task_id, attempts[t["task_id"]])
                for t in batch
            ]

            try:
                if node_workers > 1 and len(tasks_args) > 1:
                    with ProcessPoolExecutor(max_workers=node_workers) as pool:
                        batch_res = list(pool.map(_process_tile_with_fault_injection, tasks_args))
                else:
                    batch_res = [_process_tile_with_fault_injection(a) for a in tasks_args]

                for res in batch_res:
                    ckpt.save_task(res["task_id"], res)
                    results.append(res)
            except RuntimeError as exc:
                # Re-queue failed batch for task re-execution
                for t in batch:
                    attempts[t["task_id"]] += 1
                    if attempts[t["task_id"]] > 3:
                        raise RuntimeError(f"Max retries exceeded for {t['task_id']}") from exc
                    queue.append(t)

    results.sort(key=lambda r: r["task_id"])
    return results


def aggregate_results(all_tile_results: List[Dict], elapsed_sec: float, mode: str, ranks: int) -> Dict:
    by_district: Dict[str, List[Dict]] = {d: [] for d in SOUTH_PUNJAB_DISTRICTS}
    for r in all_tile_results:
        by_district.setdefault(r["district"], []).append(r)

    district_summaries: Dict[str, Dict] = {}
    all_alerts: List[Dict] = []

    for d in SOUTH_PUNJAB_DISTRICTS:
        t_list = by_district.get(d, [])
        d_alerts = [a for r in t_list for a in r["alerts"]]
        all_alerts.extend(d_alerts)
        avg_ndvi = float(np.mean([r["mean_ndvi"] for r in t_list])) if t_list else 0.0
        avg_cloud = float(np.mean([r["cloud_fraction"] for r in t_list])) if t_list else 0.0
        district_summaries[d] = {
            "district": d,
            "tiles_processed": len(t_list),
            "avg_ndvi": round(avg_ndvi, 5),
            "avg_cloud_fraction": round(avg_cloud, 5),
            "alert_count": len(d_alerts),
        }

    return {
        "mode": mode,
        "ranks": ranks,
        "elapsed_sec": round(elapsed_sec, 4),
        "district_summaries": district_summaries,
        "alerts": all_alerts,
        "tile_results": sorted(all_tile_results, key=lambda x: x["task_id"]),
    }


def run_hybrid_pipeline(
    cfg: PipelineConfig = DEFAULT_CONFIG,
    node_workers: int = 2,
    simulate_failure_task_id: Optional[str] = None,
    clear_checkpoints: bool = True,
) -> Optional[Dict]:
    ckpt = CheckpointManager(cfg.checkpoint_dir)

    if HAS_MPI:
        comm = MPI.COMM_WORLD
        rank = comm.Get_rank()
        size = comm.Get_size()
        if rank == 0 and clear_checkpoints:
            ckpt.clear()
        comm.Barrier()

        start = time.perf_counter()
        my_districts = [d for idx, d in enumerate(SOUTH_PUNJAB_DISTRICTS) if idx % size == rank]
        local_tiles: List[Dict] = []
        for d in my_districts:
            local_tiles.extend(generate_district_tiles(d, cfg))

        local_results = process_tiles_on_node(
            local_tiles,
            cfg,
            node_workers=node_workers,
            simulate_failure_task_id=simulate_failure_task_id if rank == 0 else None,
        )
        gathered = comm.gather(local_results, root=0)
        elapsed = time.perf_counter() - start

        if rank == 0:
            merged = [item for sublist in gathered for item in sublist]
            summary = aggregate_results(merged, elapsed, mode="hybrid_mpi_multiprocess", ranks=size)
            os.makedirs(cfg.output_dir, exist_ok=True)
            with open(os.path.join(cfg.output_dir, "latest_results.json"), "w", encoding="utf-8") as f:
                json.dump(summary, f, indent=2)
            return summary
        return None
    else:
        if clear_checkpoints:
            ckpt.clear()
        start = time.perf_counter()
        all_tiles: List[Dict] = []
        for d in SOUTH_PUNJAB_DISTRICTS:
            all_tiles.extend(generate_district_tiles(d, cfg))

        tile_results = process_tiles_on_node(
            all_tiles,
            cfg,
            node_workers=node_workers,
            simulate_failure_task_id=simulate_failure_task_id,
        )
        elapsed = time.perf_counter() - start
        summary = aggregate_results(tile_results, elapsed, mode="hybrid_fallback_multiprocess", ranks=1)
        os.makedirs(cfg.output_dir, exist_ok=True)
        with open(os.path.join(cfg.output_dir, "latest_results.json"), "w", encoding="utf-8") as f:
            json.dump(summary, f, indent=2)
        return summary


if __name__ == "__main__":
    out = run_hybrid_pipeline(node_workers=2, simulate_failure_task_id="Multan::tile_1")
    if out is not None:
        print(
            f"[{out['mode']}] Completed in {out['elapsed_sec']}s | "
            f"Districts: {len(out['district_summaries'])} | Alerts: {len(out['alerts'])}"
        )