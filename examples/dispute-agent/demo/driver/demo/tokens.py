"""Makes this run's tokens: ``python -m demo.tokens``.

The names, roles and types are those of ``tokens.example.json``. The gateway's volume gets the
hashes (its tokens file); the driver's volume gets one file per token. Nothing is printed.
"""

import hashlib
import json
import os
import secrets
from pathlib import Path

EXAMPLE = Path(__file__).resolve().parent.parent / "tokens.example.json"
GATEWAY_FILE = Path("/run/gateway-tokens/tokens.toml")
CLIENT_DIR = Path("/run/client-tokens")
#: The tokens of ``tokens.example.json``.
NAMES = ("admin", "feeder", "back-office")


def main() -> None:
    entries = []
    for entry in json.loads(EXAMPLE.read_text())["tokens"]:
        token = f"truso_{secrets.token_hex(32)}"
        path = CLIENT_DIR / entry["name"]
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o400)
        with os.fdopen(descriptor, "w") as file:
            file.write(token)
        # A JSON string or list of strings reads the same in TOML.
        entries.append(
            "[[token]]\n"
            f"name = {json.dumps(entry['name'])}\n"
            f'sha256 = "{hashlib.sha256(token.encode()).hexdigest()}"\n'
            f"roles = {json.dumps(entry['roles'])}\n"
            f"types = {json.dumps(entry['types'])}\n"
        )
    GATEWAY_FILE.write_text("\n".join(entries))
    # Read by the gateway's unprivileged user; it holds hashes only.
    GATEWAY_FILE.chmod(0o444)


if __name__ == "__main__":
    main()
