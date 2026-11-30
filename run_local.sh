#!/usr/bin/env bash
# 本机（无 Docker 环境时）试跑入口：./run_local.sh
# 数据默认放 ./local-data，端口可由 PORT 覆盖。
set -euo pipefail
cd "$(dirname "$0")"
export DATA_DIR="${DATA_DIR:-$(pwd)/local-data}"
export PORT="${PORT:-8000}"
mkdir -p "$DATA_DIR"

# 优先用系统 Flask；系统没有时回退到用户自定义安装目录（如 /tmp/pylibs）
if ! python3 -c "import flask" 2>/dev/null; then
  extra="$(ls -d /tmp/pylibs/lib/python*/site-packages 2>/dev/null | head -1 || true)"
  [ -n "$extra" ] && export PYTHONPATH="${PYTHONPATH:-}:$extra:$(pwd)" \
                  || { echo "未找到 Flask，请先 pip install -r requirements.txt"; exit 1; }
else
  export PYTHONPATH="${PYTHONPATH:-}:$(pwd)"
fi

exec python3 -m flask --app app.web:app run --host 0.0.0.0 --port "$PORT"
