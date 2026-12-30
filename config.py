from dataclasses import dataclass
from typing import Dict, List

SOUTH_PUNJAB_DISTRICTS: List[str] = [
    "Multan",
    "Bahawalpur",
    "Rahim Yar Khan",
    "Lodhran",
    "Vehari",
    "Khanewal",
    "Muzaffargarh",
    "Dera Ghazi Khan",
    "Rajanpur",
    "Layyah",
    "Bahawalnagar",
]

@dataclass(frozen=True)
class PipelineConfig:
    tile_size: int = 256          # 256x256 pixels per Sentinel-2 style tile
    tiles_per_district: int = 8   # Increase for larger workload / scaling tests
    num_fields_per_tile: int = 10
    ndvi_stress_threshold: float = 0.35
    cloud_max_fraction: float = 0.70
    checkpoint_dir: str = "checkpoints"
    output_dir: str = "outputs"
    # Analytical cost model parameters (USD per node-hour)
    node_cost_per_hour: float = 0.85
    gpu_hour_cost: float = 1.40

DEFAULT_CONFIG = PipelineConfig()

DISTRICT_AREA_HA: Dict[str, int] = {
    "Multan": 372_000,
    "Bahawalpur": 2_483_000,
    "Rahim Yar Khan": 1_188_000,
    "Lodhran": 277_800,
    "Vehari": 436_400,
    "Khanewal": 434_900,
    "Muzaffargarh": 824_900,
    "Dera Ghazi Khan": 1_192_200,
    "Rajanpur": 1_231_900,
    "Layyah": 629_100,
    "Bahawalnagar": 887_800,
}