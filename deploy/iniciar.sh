#!/bin/sh
set -eu
# Un directorio nuevo por arranque, compartido por todos los procesos de Gunicorn.
PROMETHEUS_MULTIPROC_DIR=$(mktemp -d /tmp/nqr1g-metricas.XXXXXXXX)
export PROMETHEUS_MULTIPROC_DIR
exec "$@"
