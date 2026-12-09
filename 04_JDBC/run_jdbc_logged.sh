#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
ROOT=${AQ_DATA_ROOT:-$HOME/air_quality_data}
SPOOL=${AQ_LOG_SPOOL:-$ROOT/logs/spool}
mkdir -p "$SPOOL" "$(dirname "$SPOOL")/pending"
job="$(date -u +%Y%m%dT%H%M%S)_$(python3 -c 'import uuid; print(uuid.uuid4().hex[:8])')"
run=${AQ_RUN_ID:-$job}
status=SUCCESS
if ! bash run_jdbc.sh; then status=FAILED
elif ! python3 verify_jdbc.py; then status=FAILED
fi
python3 - "$SPOOL" "$run" "$job" "$status" <<'PY'
import json,sys
from pathlib import Path
from datetime import datetime,timezone
spool=Path(sys.argv[1]); run,job,status=sys.argv[2:]
p=spool.parent/'pending'/f'{job}.json'
p.write_text(json.dumps(dict(timestamp=datetime.now(timezone.utc).isoformat(),run_id=run,job_id=job,file_name=None,component='jdbc',status=status,input_rows=None,output_rows=2346464 if status=='SUCCESS' else None,reject_rows=None,message='JDBC export and CSV count verification' if status=='SUCCESS' else 'JDBC export or verification failed'))+'\n'); p.replace(spool/p.name)
PY
[[ "$status" == SUCCESS ]]
