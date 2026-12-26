import ast
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


def token_functions():
    tree = ast.parse((ROOT / "Token.py").read_text())
    token = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == "Token")
    names = {"_replace_dump_pages", "_write_dump_endpoints", "_store_dump_cache"}
    methods = [node for node in token.body if isinstance(node, ast.FunctionDef) and node.name in names]
    namespace = {"os": os, "json": json, "tempfile": tempfile}
    exec(compile(ast.Module(body=methods, type_ignores=[]), "Token.py", "exec"), namespace)
    return namespace


class TokenDumpSecurityTests(unittest.TestCase):
    def test_static_pages_and_private_cache(self):
        methods = token_functions()
        template = (ROOT / "Storage/Token/web/index.html").read_text()
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            self.assertNotIn("ENCRYPTED_DUMP", template)
            self.assertNotIn("data.json", template)
            dump = root / "dist/Token/dumps/123"
            dump.mkdir(parents=True)
            (dump / "data.json").write_text("private")
            (dump / "index.html").write_text("private")
            methods["_replace_dump_pages"](str(root / "dist"), template)
            self.assertFalse((dump / "data.json").exists())
            self.assertEqual((dump / "index.html").read_text(), template)
            methods["_store_dump_cache"](root, "{}")
            self.assertEqual((root / "dump-cache.json").stat().st_mode & 0o777, 0o600)

    def test_manifest_and_every_chunk_require_owner(self):
        write = token_functions()["_write_dump_endpoints"]
        with tempfile.TemporaryDirectory() as work:
            directory = Path(work)
            payload = "a" * 750_001
            write(directory, "123", 42, payload)
            chunks = {}
            manifest = None
            for path in directory.glob("*.js"):
                self.assertLess(path.stat().st_size, 1_000_000)
                source = path.read_text().replace(
                    "import { EndpointError } from 'sdk'", "class EndpointError extends Error {}"
                ).replace("export default async function", "async function run")
                source += """
                ;(async () => {
                  for (const ctx of [{}, {initData:{user:{id:5}}}]) {
                    let denied = false
                    try { await run({user_id:42}, ctx) } catch { denied = true }
                    if (!denied) throw Error("unauthorized result")
                  }
                  console.log(JSON.stringify(await run({}, {initData:{user:{id:42}}})))
                })().catch(error => { console.error(error); process.exit(1) })
                """
                result = json.loads(subprocess.check_output(["node"], input=source, text=True))
                if "parts" in result:
                    manifest = result["parts"]
                else:
                    chunks[path.stem] = result["chunk"]
            self.assertIsNotNone(manifest)
            self.assertEqual("".join(chunks[name] for name in manifest), payload)


if __name__ == "__main__":
    unittest.main()
