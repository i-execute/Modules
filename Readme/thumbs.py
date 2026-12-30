from pathlib import Path
from PIL import Image

root = Path(__file__).resolve().parents[1]
out = root / "Storage" / "Cards"
out.mkdir(exist_ok=True)
for module in root.glob("*.py"):
    banner = root / "Storage" / module.stem / "MetaBanner.jpeg"
    if banner.exists():
        with Image.open(banner) as image:
            image.thumbnail((840, 420), Image.Resampling.LANCZOS)
            image.convert("RGB").save(out / (module.stem + ".jpg"), quality=91, optimize=True, progressive=True, subsampling=0)
