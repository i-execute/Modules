# Execute Forge artwork

Use Node.js 18 or later from the repository root. The README generator has no external dependencies.

```sh
node Readme/gen-assets.js
```

The optional JPEG renderer uses Chromium and [Lucide](Lucide-LICENSE.txt). Install the rendering tools in a temporary directory. If Chromium is already installed, set `CHROMIUM_PATH` to its executable and skip the browser installation.

```sh
tools=$(mktemp -d)
npm install --prefix "$tools" playwright-core@1.60.0 lucide-static@0.468.0
"$tools/node_modules/.bin/playwright-core" install chromium
NODE_PATH="$tools/node_modules" node Readme/artwork.js
```

Pass module names after `artwork.js` to render only those modules. Pass `logo` for the static PNG. The artwork list uses Python file stems as keys. Each entry in [artwork.json](artwork.json) specifies a Lucide icon, a short English description and a palette name from artwork.js. Add new modules to both that file and [full.txt](../full.txt).

The renderer reads existing `Origin.jpeg` files without color filters and never writes to them. Manager is a legacy banner outside the catalog. It has no status screens. The animated logo, its static pose and the README header share [forge.js](forge.js).

The Render README workflow runs on main pushes, daily and on manual dispatch. It reads module versions from Python files and the star count from GitHub. Run `Readme/thumbs.py` with Pillow 11.3.0 in a temporary virtual environment to refresh the 840 by 420 gallery previews before running the Node generator. Set `REPO_STARS` to refresh the star badge locally. The previews in Storage/Cards leave full banners and original artwork untouched.
