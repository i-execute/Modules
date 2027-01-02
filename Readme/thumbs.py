from pathlib import Path
from PIL import Image, ImageDraw

root = Path(__file__).resolve().parents[1]
out = root / "Storage" / "Readme" / "Cards"
out.mkdir(exist_ok=True)
size = (840, 420)
mask = Image.new("L", (3360, 1680))
ImageDraw.Draw(mask).rounded_rectangle((0, 0, 3359, 1679), radius=152, fill=255)
mask = mask.resize(size, Image.Resampling.LANCZOS)
for module in root.glob("*.py"):
    banner = root / "Storage" / module.stem / "MetaBanner.jpeg"
    if banner.exists():
        with Image.open(banner) as image:
            preview = image.convert("RGB").resize(size, Image.Resampling.LANCZOS)
            preview.putalpha(mask)
            preview.save(out / (module.stem + ".webp"), quality=90, method=4)
