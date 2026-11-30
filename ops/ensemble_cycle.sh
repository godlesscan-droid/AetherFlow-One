#!/usr/bin/env bash
set -Eeuo pipefail
cd /opt/aetherflow-one

export OMP_NUM_THREADS=1
export OPENBLAS_NUM_THREADS=1
export POLARS_MAX_THREADS=1

environments/rinng/bin/python ops/rinng_projection.py
environments/rinng/bin/python ops/ensemble_dataset.py
