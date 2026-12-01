"""Check distributable archives do not contain local instructions or credentials."""

from pathlib import Path
import sys
import tarfile
import zipfile

root = Path(sys.argv[1])
archives = list(root.glob("*.whl")) + list(root.glob("*.tar.gz"))
if not archives:
    raise RuntimeError("no package archives found")
for archive in archives:
    if archive.suffix == ".whl":
        with zipfile.ZipFile(archive) as package:
            names = package.namelist()
        if "meshcompute/__init__.py" not in names:
            raise RuntimeError("wheel lacks the Python package")
    else:
        with tarfile.open(archive) as package:
            names = package.getnames()
    for name in names:
        path = Path(name)
        if path.name in {"AGENTS.md", "ROADMAP.md"} or any(
            part in {".git", ".env", "__pycache__"} for part in path.parts
        ):
            raise RuntimeError(f"local-only file in {archive}: {name}")
    print(f"{archive.name}: {len(names)} entries audited")
