import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
sdk = Path(sys.argv[1])
with tempfile.TemporaryDirectory() as tmp:
    inc = Path(tmp)
    for name in ("esp_mesh.h", "esp_now.h", "esp_wifi_types_generic.h"):
        shutil.copyfile(sdk / name, inc / name)
    for name in (
        "esp_err.h", "esp_wifi.h", "esp_wifi_types.h", "esp_mesh_internal.h",
        "sdkconfig.h", "esp_event_base.h", "esp_interface.h", "lwip/ip_addr.h",
        "freertos/FreeRTOS.h", "freertos/queue.h", "freertos/task.h",
    ):
        (inc / name).parent.mkdir(exist_ok=True)
        (inc / name).touch()
    exe = inc / ("wifi-test.exe" if os.name == "nt" else "wifi-test")
    for hz in (100, 1000):
        subprocess.run([
            os.getenv("CC", "cc"), "-std=c11", "-O2", "-Wall", "-Wextra", "-Werror",
            f"-DconfigTICK_RATE_HZ={hz}", "-I.", "-isystem", tmp,
            "-include", "host/platform.h", "reddb_wifi.c", "host/test.c", "-o", exe,
        ], cwd=root, check=True)
        for mode in ("mesh", "now"):
            subprocess.run([exe, mode], check=True)
