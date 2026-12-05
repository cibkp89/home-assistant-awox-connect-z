"""The manifest must announce every lamp type the advertisement parser accepts."""
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(root / "custom_components" / "awox_connect_z"))

manifest = json.loads(
    (root / "custom_components" / "awox_connect_z" / "manifest.json").read_text()
)
starts = {
    bytes(matcher["manufacturer_data_start"])
    for matcher in manifest["bluetooth"]
    if matcher.get("manufacturer_id") == 352
}

# Mirror of advertisement.AWOX_CONNECT_Z_DATA_PREFIXES, read from source so the
# test does not need Home Assistant installed.
source = (
    root / "custom_components" / "awox_connect_z" / "advertisement.py"
).read_text()
assert "bytes((0x96, 0x20))" in source and "bytes((0x97, 0x20))" in source

for prefix in (bytes((0x96, 0x20)), bytes((0x97, 0x20))):
    assert prefix in starts, f"manifest does not discover lamps starting {prefix.hex(' ')}"
    assert all(
        m.get("connectable") for m in manifest["bluetooth"]
    ), "Connect.Z discovery must stay connectable-only"

print("discovery matcher tests passed")
