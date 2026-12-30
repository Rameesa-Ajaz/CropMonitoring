import json
import os
from typing import Dict, Optional


class CheckpointManager:
    """Persists completed task results so interrupted or failed runs resume cleanly."""

    def __init__(self, checkpoint_dir: str):
        self.checkpoint_dir = checkpoint_dir
        os.makedirs(self.checkpoint_dir, exist_ok=True)

    def _path_for_task(self, task_id: str) -> str:
        safe_name = task_id.replace("::", "__").replace(" ", "_") + ".json"
        return os.path.join(self.checkpoint_dir, safe_name)

    def load_task(self, task_id: str) -> Optional[Dict]:
        path = self._path_for_task(task_id)
        if not os.path.exists(path):
            return None
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def save_task(self, task_id: str, result: Dict) -> None:
        path = self._path_for_task(task_id)
        tmp_path = path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(result, f)
        os.replace(tmp_path, path)

    def clear(self) -> None:
        if not os.path.exists(self.checkpoint_dir):
            return
        for fname in os.listdir(self.checkpoint_dir):
            if fname.endswith(".json") or fname.endswith(".tmp"):
                os.remove(os.path.join(self.checkpoint_dir, fname))