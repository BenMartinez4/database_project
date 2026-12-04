import shlex
import sys
from typing import TextIO

from kvstore.engine import KVEngine


def run_cli(
    engine: KVEngine | None = None,
    stdin: TextIO = sys.stdin,
    stdout: TextIO = sys.stdout,
) -> int:
    db = engine if engine is not None else KVEngine()
    for raw_line in stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            tokens = shlex.split(line)
        except ValueError as exc:
            stdout.write(f"ERR parse error: {exc}\n")
            stdout.flush()
            continue
        if not tokens:
            continue
        cmd = tokens[0].upper()
        if cmd in ("EXIT", "QUIT"):
            stdout.write("OK\n")
            stdout.flush()
            break
        output = db.execute(tokens)
        if cmd == "RANGE" and output.startswith("[") and output.endswith("]"):
            output = output[1:-1]
        stdout.write(f"{output}\n")
        stdout.flush()
    return 0
