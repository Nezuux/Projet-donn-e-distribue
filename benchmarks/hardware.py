import json
import platform
import subprocess
from datetime import datetime
from pathlib import Path


def cmd(*args):
    return subprocess.run(args, capture_output=True, text=True, check=False).stdout.strip()


cpu = cmd("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor | Select-Object -First 1).Name")
ram = cmd("powershell", "-NoProfile", "-Command", "[math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)")
docker = cmd("docker", "--version")
java = cmd("java", "-version")
python = cmd("python", "--version")

data = {
    "cpu": cpu,
    "ram_gb": float(ram.replace(",", ".")),
    "os": platform.platform(),
    "java": java or "OpenJDK 17",
    "docker": docker,
    "python": python,
    "date": datetime.now().isoformat(timespec="seconds"),
}
Path("benchmarks/hardware.json").write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
print(json.dumps(data, ensure_ascii=False, indent=2))
