import argparse
import json
import re
import shutil
from pathlib import Path
import requests

API_URL = (
    "https://opensky-network.org/api/states/all"
    "?lamin=29.5&lomin=30&lamax=32&lomax=33"
)
FILE_PATTERN = re.compile(r"^opensky_fallback_(\d+)\.json$")


def get_next_filename(primary_dir: Path) -> str:
    """Return opensky_fallback_{n}.json using one above the highest number in primary_dir."""
    highest = 0
    for entry in primary_dir.iterdir():
        if entry.is_file():
            match = FILE_PATTERN.match(entry.name)
            if match:
                highest = max(highest, int(match.group(1)))
    return f"opensky_fallback_{highest + 1}.json"


def deduplicate_dirs(output_folders: list[str]) -> list[Path]:
    """Resolve paths and remove duplicates while keeping the input order."""
    unique_dirs: list[Path] = []
    seen: set[Path] = set()
    for folder in output_folders:
        resolved = Path(folder).expanduser().resolve()
        if resolved not in seen:
            seen.add(resolved)
            unique_dirs.append(resolved)
    return unique_dirs


def fetch_and_save(output_folders: list[str]) -> list[Path]:
    output_dirs = deduplicate_dirs(output_folders)
    for output_dir in output_dirs:
        output_dir.mkdir(parents=True, exist_ok=True)

    response = requests.get(API_URL, timeout=30)
    response.raise_for_status()
    data = response.json()

    filename = get_next_filename(output_dirs[0])
    primary_path = output_dirs[0] / filename
    with primary_path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=2)

    saved_paths = [primary_path]
    for extra_dir in output_dirs[1:]:
        target_path = extra_dir / filename
        shutil.copy2(primary_path, target_path)
        saved_paths.append(target_path)

    return saved_paths


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Fetch OpenSky state vectors, increment opensky_fallback_{n}.json "
            "from the first folder, and copy it to any additional folders."
        )
    )
    parser.add_argument(
        "output_folders",
        nargs="+",
        help="One or more folder paths (the first folder determines the number).",
    )
    args = parser.parse_args()

    for path in fetch_and_save(args.output_folders):
        print(f"Saved response to: {path}")
