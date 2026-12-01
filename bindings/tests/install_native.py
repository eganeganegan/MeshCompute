"""Verify CMake install/find_package and compile the documented C/C++ examples."""

import argparse
from pathlib import Path
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def run(*args):
    subprocess.run([str(x) for x in args], check=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--profile", default="debug", choices=["debug", "release"])
    args = p.parse_args()
    library = (
        ROOT
        / "target"
        / args.profile
        / ("libmeshffi.dylib" if sys.platform == "darwin" else "libmeshffi.so")
    )
    with tempfile.TemporaryDirectory(prefix="mesh-install-") as tmp:
        root = Path(tmp)
        run(
            "cmake",
            "-S",
            ROOT / "bindings/c",
            "-B",
            root / "build",
            "-DMESH_LIBRARY=" + str(library),
            "-DCMAKE_INSTALL_PREFIX=" + str(root / "prefix"),
        )
        run("cmake", "--install", root / "build")
        source = root / "consumer"
        source.mkdir()
        (source / "CMakeLists.txt").write_text(
            "cmake_minimum_required(VERSION 3.20)\nproject(consumer LANGUAGES C CXX)\n"
            "find_package(MeshCompute 1 CONFIG REQUIRED)\n"
            "add_executable(check check.c)\ntarget_link_libraries(check PRIVATE MeshCompute::meshffi)\n"
            f'add_executable(task_c "{ROOT}/bindings/examples/task.c")\n'
            "target_link_libraries(task_c PRIVATE MeshCompute::meshffi)\n"
            f'add_executable(task_cpp "{ROOT}/bindings/examples/task.cpp")\n'
            "target_compile_features(task_cpp PRIVATE cxx_std_17)\n"
            "target_link_libraries(task_cpp PRIVATE MeshCompute::meshffi)\n"
        )
        (source / "check.c").write_text(
            "#include <meshcompute/mesh.h>\nint main(void){return (mesh_abi_version_v1()>>16)==1 ? 0 : 1;}\n"
        )
        run(
            "cmake",
            "-S",
            source,
            "-B",
            root / "consumer-build",
            "-DCMAKE_PREFIX_PATH=" + str(root / "prefix"),
        )
        run("cmake", "--build", root / "consumer-build")
        run(root / "consumer-build/check")


if __name__ == "__main__":
    main()
