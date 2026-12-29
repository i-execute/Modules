import re
from hashlib import sha256
from pathlib import Path
from unittest import TestCase

from PIL import Image


ROOT = Path(__file__).resolve().parents[1]


class ModuleArtworkTests(TestCase):
    def test_gallery_and_loader(self):
        readme = (ROOT / "README.md").read_text()
        names = (ROOT / "full.txt").read_text().splitlines()
        self.assertCountEqual(names, [path.stem for path in ROOT.glob("*.py")])
        hashes = set()
        for name in names:
            with self.subTest(module=name):
                folder = ROOT / "Storage" / name
                banner = f"Storage/{name}/MetaBanner.jpeg"
                source = (ROOT / f"{name}.py").read_text()
                urls = re.findall(r"^# meta banner: (\S+)", source, re.M)
                self.assertEqual(urls, [f"https://raw.githubusercontent.com/i-execute/Modules/main/{banner}"])
                self.assertEqual(readme.count(f'src="{banner}"'), 1)
                self.assertIn(f'href="{name}.py"', readme)
                self.assertEqual(f'href="Storage/{name}/Origin.jpeg"' in readme, (folder / "Origin.jpeg").is_file())
                for asset in ("MetaBanner", "Greetings", "Reloading"):
                    path = folder / f"{asset}.jpeg"
                    with Image.open(path) as image:
                        image.load()
                        self.assertEqual(image.format, "JPEG")
                        self.assertEqual(image.width, image.height * 2)
                        self.assertGreaterEqual(image.width, 960)
                    digest = sha256(path.read_bytes()).digest()
                    self.assertNotIn(digest, hashes, path)
                    hashes.add(digest)
