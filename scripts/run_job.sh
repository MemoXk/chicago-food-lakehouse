#!/usr/bin/env bash
# Run one job on the course Spark cluster and copy its result files back into ./results.
# Usage: scripts/run_job.sh jobs/03_incremental_load.py --batch 2
set -euo pipefail
export MSYS_NO_PATHCONV=1
hostpath() { if command -v cygpath >/dev/null 2>&1; then cygpath -w "$1"; else echo "$1"; fi; }
REPO="$(cd "$(dirname "$0")/.." && pwd)"
APP=/opt/food-lakehouse
TAB=$'\t'                                  # Ivy's dependency report lines start with a tab
JOB="$1"; shift
TAG="$(basename "$JOB" .py)"; [ $# -gt 0 ] && TAG="${TAG}_$(echo "$*" | tr -c 'A-Za-z0-9' '_' | sed 's/__*/_/g; s/^_//; s/_$//')"
mkdir -p "$REPO/results/logs"

docker exec spark-master bash -c "rm -rf $APP/src $APP/jobs $APP/conf $APP/tests $APP/tools && mkdir -p $APP/results"
for d in conf src jobs tests tools; do docker cp "$(hostpath "$REPO/$d")" spark-master:$APP/; done

echo ">>> spark-submit $JOB $*"
set +e
docker exec -w $APP spark-master /opt/spark/bin/spark-submit \
    --properties-file $APP/conf/spark-defaults.conf $APP/$JOB "$@" 2>&1 \
  | grep --line-buffered -vE "^${TAB}(found |downloading |\[SUCCESSFUL|confs:|::|\||-{5,}|io\.delta#|org\.antlr#)|^:: |Ivy Default|jars for the packages|added as a dependency|artifacts copied" \
  | tee "$REPO/results/logs/$TAG.log"
STATUS=${PIPESTATUS[0]}
set -e
docker cp spark-master:$APP/results/. "$(hostpath "$REPO/results")"
echo ">>> exit status $STATUS (log: results/logs/$TAG.log)"
exit $STATUS
