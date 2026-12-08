"""Auto-compiler & loader for the Pump-Aegis C99 HFT kernel (`_accel.c`)."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import subprocess
import sys
import sysconfig


def _load_accel():
    pkg_dir = Path(__file__).resolve().parent
    c_src = pkg_dir / "_accel.c"
    ext = sysconfig.get_config_var("EXT_SUFFIX") or ".so"
    so_path = pkg_dir / f"_accel{ext}"
    if not so_path.exists() or (c_src.exists() and c_src.stat().st_mtime_ns > so_path.stat().st_mtime_ns):
        inc = sysconfig.get_path("include")
        link_flags = ["-undefined", "dynamic_lookup"] if sys.platform == "darwin" else []
        target = so_path
        try:
            subprocess.check_call(
                ["gcc", "-O3", "-march=native", "-shared", "-fPIC", *link_flags, f"-I{inc}", str(c_src), "-o", str(target)],
                stderr=subprocess.PIPE,
            )
        except Exception:
            cache_dir = Path.home() / ".cache" / "pump_aegis"
            cache_dir.mkdir(parents=True, exist_ok=True)
            target = cache_dir / f"_accel{ext}"
            subprocess.check_call(["gcc", "-O3", "-shared", "-fPIC", *link_flags, f"-I{inc}", str(c_src), "-o", str(target)])
        so_path = target
    spec = importlib.util.spec_from_file_location("pump_aegis._accel", str(so_path))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["pump_aegis._accel"] = mod
    spec.loader.exec_module(mod)
    return mod


accel = _load_accel()
