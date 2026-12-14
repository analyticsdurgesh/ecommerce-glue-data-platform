"""Build dist/etl_lib.zip, the library the Glue jobs import through --extra-py-files."""
from __future__ import annotations

import json
import sys
import zipfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
DIST = ROOT / "dist"


def build_zip() -> Path:
    DIST.mkdir(exist_ok=True)
    target = DIST / "etl_lib.zip"
    files: dict[str, str] = {}
    for base, package in ((ROOT / "glue_jobs", "etl_lib"), (ROOT, "data_quality")):
        for py in sorted((base / package).glob("*.py")):
            files[f"{package}/{py.name}"] = py.read_text("utf-8")
    # The Glue runtime has no PyYAML, so ship the rules as JSON.
    for name in ("rules", "reference"):
        data = yaml.safe_load((ROOT / "data_quality" / f"{name}.yaml").read_text("utf-8"))
        files[f"data_quality/{name}.json"] = json.dumps(data, indent=1, sort_keys=True)
    with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as z:
        for name, text in sorted(files.items()):
            info = zipfile.ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0))  # same input, same bytes
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            z.writestr(info, text)
    return target


if __name__ == "__main__":
    print(build_zip())
    sys.exit(0)
