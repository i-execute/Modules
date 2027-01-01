# Execute Forge artwork

Use Node.js 18 or later from the repository root. The README generator has no external dependencies.

```sh
node Readme/gen-assets.js
```

The automatic JPEG renderer uses Python 3.9 or later to extract class docstrings without importing modules. It uses Chromium and [Lucide](Lucide-LICENSE.txt). Install the rendering tools in a temporary directory. If Chromium is already installed, set `CHROMIUM_PATH` to its executable and skip the browser installation.

```sh
tools=$(mktemp -d)
npm install --prefix "$tools" playwright-core@1.60.0 lucide-static@0.468.0
"$tools/node_modules/.bin/playwright-core" install --only-shell chromium
NODE_PATH="$tools/node_modules" node Readme/artwork.js
```

Pass module names after `artwork.js` to render only those modules. Pass `logo` for the static PNG. The artwork list uses Python file stems as keys. Each entry in [artwork.json](artwork.json) specifies a Lucide icon, a fallback description for modules without a class docstring, a palette name and a style number (3, 5, 15, 16, 20, 21 or 22). Add new modules to both that file and [full.txt](../full.txt).

The renderer reads existing `Origin.jpeg` files without color filters and never writes to them. Manager is a legacy banner outside the catalog. The 16 modules with topic notifications share [ExecuteForge.mp4](../Storage/Assets/ExecuteForge.mp4) for first load and reload. The H.264 video is silent, 1920 × 1080 at 60 fps for 3.75 seconds. Keep the video attributes in sync when replacing it. The animated logo, its static pose and the README header share [forge.js](forge.js).

The Render README workflow runs on main pushes, daily at 00:00 UTC and on manual dispatch. It renders every module banner before refreshing thumbnails and README. It reads module versions from Python files and the star count from GitHub. Run `Readme/thumbs.py` with Pillow 11.3.0 in a temporary virtual environment to refresh the 840 by 420 gallery previews before running the Node generator. Set `REPO_STARS` to refresh the star badge locally. The 840 by 420 WebP previews use a transparent rounded mask. Full JPEG banners remain available through the gallery links. The photo frame follows the intrinsic aspect ratio of each source image.

Each root Python module needs a numeric `__version__` tuple and a `# pallet = #rrggbb` value from [Pallet.json](../Storage/Assets/Pallet.json). The same version appears on the banner and Source button. The module color fills the main panel. In layout 16 the named tone sets the outside border. New modules without an artwork entry use a box icon and layout 5. The default render leaves the legacy Manager banner and standalone logo unchanged.
