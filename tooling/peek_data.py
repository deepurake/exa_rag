from __future__ import annotations

import argparse
import json
from itertools import islice
from pathlib import Path
from typing import Iterable, List


DEFAULT_PATH = "data/part-00000-c248992d-13b8-4cd1-b109-727632af00ce.c001.json"


def load_pages(lines: Iterable[str], page_size: int) -> Iterable[List[dict]]:
    """Yield lists of JSON objects in batches of size page_size."""
    while True:
        chunk = list(islice(lines, page_size))
        if not chunk:
            return
        yield [json.loads(line) for line in chunk]


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Page through newline-delimited JSON data."
    )
    parser.add_argument(
        "path",
        nargs="?",
        default=DEFAULT_PATH,
        help=f"Path to NDJSON file (default: {DEFAULT_PATH})",
    )
    parser.add_argument(
        "-n",
        "--page-size",
        type=int,
        default=5,
        help="Number of records to show per page (default: 5)",
    )
    args = parser.parse_args()

    file_path = Path(args.path)
    if not file_path.exists():
        parser.error(f"File not found: {file_path}")

    with file_path.open("r", encoding="utf-8") as handle:
        for idx, page in enumerate(load_pages(handle, args.page_size), 1):
            print(f"--- Page {idx} ---")
            print(json.dumps(page, indent=2))

            if len(page) < args.page_size:
                break

            try:
                user_input = input(
                    "Press Enter for next page, or type 'q' to quit: "
                ).strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break

            if user_input.lower() == "q":
                break


if __name__ == "__main__":
    main()
