import math
from config import PipelineConfig, SOUTH_PUNJAB_DISTRICTS
from data_generator import generate_all_districts
from hybrid_pipeline import run_hybrid_pipeline
from serial_pipeline import run_serial_pipeline


def verify_against_serial() -> None:
    cfg = PipelineConfig(tile_size=128, tiles_per_district=4)
    dataset = generate_all_districts(cfg, SOUTH_PUNJAB_DISTRICTS)

    serial_res = run_serial_pipeline(dataset=dataset, cfg=cfg)
    hybrid_res = run_hybrid_pipeline(cfg=cfg, node_workers=2, clear_checkpoints=True)

    assert hybrid_res is not None
    assert len(serial_res["tile_results"]) == len(hybrid_res["tile_results"])

    s_map = {r["task_id"]: r for r in serial_res["tile_results"]}
    h_map = {r["task_id"]: r for r in hybrid_res["tile_results"]}

    for task_id, s_item in s_map.items():
        h_item = h_map[task_id]
        assert math.isclose(s_item["mean_ndvi"], h_item["mean_ndvi"], rel_tol=1e-4, abs_tol=1e-4), (
            f"NDVI mismatch on {task_id}: {s_item['mean_ndvi']} vs {h_item['mean_ndvi']}"
        )
        assert math.isclose(s_item["cloud_fraction"], h_item["cloud_fraction"], rel_tol=1e-4, abs_tol=1e-4), (
            f"Cloud mismatch on {task_id}"
        )

    assert len(serial_res["alerts"]) == len(hybrid_res["alerts"]), (
        f"Alert count mismatch: {len(serial_res['alerts'])} vs {len(hybrid_res['alerts'])}"
    )

    print("VERIFICATION PASSED: Hybrid output matches serial reference within tolerance.")
    print(f"Serial time: {serial_res['elapsed_sec']}s | Hybrid time: {hybrid_res['elapsed_sec']}s")


if __name__ == "__main__":
    verify_against_serial()