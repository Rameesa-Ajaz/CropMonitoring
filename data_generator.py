import os
import numpy as np
from typing import Dict, List, Tuple
from config import PipelineConfig, SOUTH_PUNJAB_DISTRICTS


def generate_district_tiles(
    district: str,
    cfg: PipelineConfig,
    seed: int = 42,
) -> List[Dict]:
    """
    Generates synthetic Sentinel-2-like tiles for a district.
    Bands:
      - red: [0.0, 1.0]
      - nir: [0.0, 1.0]
      - cloud_mask: boolean array (True = cloudy pixel)
      - field_mask: integer array [1..num_fields_per_tile]
    """
    rng = np.random.default_rng(abs(hash((district, seed))) % (2**32))
    tiles: List[Dict] = []

    for t_idx in range(cfg.tiles_per_district):
        h = w = cfg.tile_size
        # Create structured field zones across the tile
        y_grid, x_grid = np.mgrid[0:h, 0:w]
        field_mask = ((x_grid // (w // 5)) + 5 * (y_grid // (h // 2))) % cfg.num_fields_per_tile + 1

        # Base reflectance
        red = rng.uniform(0.04, 0.22, size=(h, w)).astype(np.float32)
        nir = rng.uniform(0.15, 0.65, size=(h, w)).astype(np.float32)

        # Inject stressed crop patches in ~25% of tiles to trigger alerts
        if rng.random() < 0.25:
            stressed_field = int(rng.integers(1, cfg.num_fields_per_tile + 1))
            mask_sf = field_mask == stressed_field
            nir[mask_sf] = np.clip(red[mask_sf] * rng.uniform(1.15, 1.45), 0.05, 0.35)

        # Cloud patches
        cloud_prob = rng.uniform(0.05, 0.35)
        cloud_noise = rng.random((h, w))
        cloud_mask = cloud_noise < cloud_prob
        red[cloud_mask] = np.clip(red[cloud_mask] + 0.45, 0.0, 1.0)
        nir[cloud_mask] = np.clip(nir[cloud_mask] + 0.40, 0.0, 1.0)

        tiles.append(
            {
                "task_id": f"{district}::tile_{t_idx}",
                "district": district,
                "tile_id": t_idx,
                "red": red,
                "nir": nir,
                "cloud_mask": cloud_mask,
                "field_mask": field_mask,
            }
        )
    return tiles


def generate_all_districts(
    cfg: PipelineConfig,
    districts: List[str] = SOUTH_PUNJAB_DISTRICTS,
    save_npz: bool = False,
) -> Dict[str, List[Dict]]:
    dataset: Dict[str, List[Dict]] = {}
    if save_npz:
        os.makedirs(cfg.output_dir, exist_ok=True)

    for d in districts:
        tiles = generate_district_tiles(d, cfg)
        dataset[d] = tiles
        if save_npz:
            out_path = os.path.join(cfg.output_dir, f"{d.replace(' ', '_')}_tiles.npz")
            np.savez_compressed(
                out_path,
                red=np.stack([t["red"] for t in tiles]),
                nir=np.stack([t["nir"] for t in tiles]),
                cloud_mask=np.stack([t["cloud_mask"] for t in tiles]),
                field_mask=np.stack([t["field_mask"] for t in tiles]),
            )
    return dataset