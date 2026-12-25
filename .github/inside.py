"""inside.py RED OBJECT...: how often the code of each object is in the program."""
import subprocess, sys

red = open(sys.argv[1], "rb").read()
for path in sys.argv[2:]:
    subprocess.run(f"for s in $(objdump -h {path} | grep -oE ' [.]text[^ ]*'); do objcopy -O binary -j $s {path} /tmp/part; "
                   "if [ $(stat -c %s /tmp/part) -gt 16 ]; then cp /tmp/part /tmp/code; fi; done", shell=True, check=True)
    code = open("/tmp/code", "rb").read()
    print(f"INSIDE {sys.argv[1]}: {path} ({len(code)} bytes) {red.count(code)} times", flush=True)
