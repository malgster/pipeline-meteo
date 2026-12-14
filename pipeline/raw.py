"""Couche brute : réponses de l'API conservées telles quelles, au format JSON Lines."""
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger(__name__)


def write_records(directory: Path, records: list[dict], filename: str | None = None) -> Path:
    """Écrit un fichier par exécution, une réponse d'API par ligne ; les fichiers existants ne sont jamais modifiés."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (filename or f"history_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.jsonl")
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    return path


def read_records(directory: Path) -> list[dict]:
    """Relit tous les fichiers JSON Lines d'un dossier ; une ligne illisible est signalée et ignorée."""
    records = []
    for path in sorted(directory.glob("*.jsonl")):
        with path.open(encoding="utf-8") as handle:
            for number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                try:
                    records.append(json.loads(line))
                except json.JSONDecodeError:
                    log.warning("ligne brute illisible ignorée: %s:%d", path, number)
    return records
