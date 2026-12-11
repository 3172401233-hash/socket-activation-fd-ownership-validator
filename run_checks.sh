#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 -m compileall -q socket_activation_fd_ownership tests
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 validate.py acceptance \
  --seeds 7,42,101,20261210 \
  --chaos-cases 8 \
  --connections 12000 \
  --output artifacts/listener-acceptance.json \
  --strict
python3 -m socket_activation_fd_ownership os-lab \
  --output artifacts/listener-os-lab.json
