#!/usr/bin/env bash
set -euo pipefail
kit=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
(cd "$kit" && sha256sum --strict --quiet -c SHA256SUMS)
exec python3 "$kit/kit.py" uninstall "$@"
