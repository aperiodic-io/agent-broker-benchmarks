#!/bin/bash
# One Silo node of a three-drive erasure set; node 0 also runs s2-lite, which
# keeps its SlateDB database (WAL included) in a bucket on that set.
set -euo pipefail
node=$1
export HOME=/tmp
/bench/silo server --address :9000 --console-address :9001 $SILO_ENDPOINTS &
silo=$!
if [ "$node" = 0 ]; then
  until [ -e /bench/s2lite-bucket-ready ]; do
    kill -0 "$silo"
    sleep 0.2
  done
  /bench/s2 lite --bucket "$S2LITE_BUCKET" --port 8080 --bind-address 0.0.0.0 --no-dashboard &
fi
wait -n
exit 1
