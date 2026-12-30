"""SparkSession creation helpers."""

import os
from pathlib import Path
import sys

from pyspark.sql import SparkSession

from src.config import (
    PROJECT_ROOT,
    SPARK_APP_NAME,
    SPARK_DRIVER_MEMORY,
    SPARK_EXECUTOR_MEMORY,
    SPARK_MASTER,
)


def _find_supported_java() -> Path | None:
    """Find an installed Java 17 runtime on common Windows locations."""
    candidates: list[Path] = []
    search_roots = [
        Path(os.environ.get("JAVA_HOME", "")),
        Path(os.environ.get("USERPROFILE", "")) / ".jdk",
        Path(os.environ.get("USERPROFILE", "")) / ".jdks",
        Path("C:/Program Files/Java"),
        Path("C:/Program Files/Eclipse Adoptium"),
        Path("C:/Program Files/Microsoft"),
    ]
    for root in search_roots:
        if not root.is_dir():
            continue
        candidates.extend(
            path
            for path in root.iterdir()
            if path.is_dir()
            and ("17" in path.name or "jdk-17" in path.name)
            and (path / "bin" / "java.exe").is_file()
        )

    for candidate in candidates:
        java_executable = candidate / "bin" / "java.exe"
        if java_executable.is_file():
            return candidate
    return None


def _configure_java_home() -> None:
    current_java_home = Path(os.environ.get("JAVA_HOME", ""))
    current_java = current_java_home / "bin" / "java.exe"
    if current_java.is_file() and "jdk-17" in current_java_home.name:
        return

    supported_java = _find_supported_java()
    if supported_java is None:
        return

    os.environ["JAVA_HOME"] = str(supported_java)
    os.environ["PATH"] = (
        f"{supported_java / 'bin'}{os.pathsep}{os.environ.get('PATH', '')}"
    )


def _configure_windows_runtime() -> None:
    hadoop_home = PROJECT_ROOT / ".spark" / "hadoop"
    winutils = hadoop_home / "bin" / "winutils.exe"
    if winutils.is_file():
        os.environ["HADOOP_HOME"] = str(hadoop_home)
        os.environ["hadoop.home.dir"] = str(hadoop_home)
        hadoop_bin = str(hadoop_home / "bin")
        if hadoop_bin not in os.environ.get("PATH", ""):
            os.environ["PATH"] = f"{hadoop_bin}{os.pathsep}{os.environ.get('PATH', '')}"

    system32 = Path(os.environ.get("SystemRoot", "C:/Windows")) / "System32"
    if system32.is_dir() and str(system32) not in os.environ.get("PATH", ""):
        os.environ["PATH"] = f"{os.environ.get('PATH', '')}{os.pathsep}{system32}"


def create_spark_session(app_name: str = SPARK_APP_NAME) -> SparkSession:
    """Create a local SparkSession with laptop-friendly settings."""
    try:
        _configure_java_home()
        _configure_windows_runtime()
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
        return (
            SparkSession.builder.appName(app_name)
            .master(SPARK_MASTER)
            .config("spark.driver.memory", SPARK_DRIVER_MEMORY)
            .config("spark.executor.memory", SPARK_EXECUTOR_MEMORY)
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.sql.adaptive.enabled", "true")
            .getOrCreate()
        )
    except Exception as exc:
        raise RuntimeError(f"Unable to start Spark: {exc}") from exc

