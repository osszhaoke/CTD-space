#!/usr/bin/env bash
# StarMap C01 · Eight Sleep 连通性与运行环境诊断启动器（Rust rustls 引擎优先 + 桌面脱敏报告回退兼容）
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

CFG_PATH="$DIR/var/ctds-c01/config.json"
RUST_BIN=""
if [[ "${CTDS_ENGINE:-auto}" != "python" ]]; then
  for rc in "$DIR/target/release/ctds" "$DIR/bin/ctds"; do
    if [[ -x "$rc" ]]; then
      RUST_BIN="$rc"
      break
    fi
  done
fi

PY_BIN=""
for cand in /opt/homebrew/bin/python3 /usr/local/bin/python3 "$(command -v python3 || true)" /usr/bin/python3; do
  if [[ -n "$cand" && -x "$cand" ]]; then
    if "$cand" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 9) else 1)' 2>/dev/null; then
      PY_BIN="$cand"
      break
    fi
  fi
done

if [[ -n "$RUST_BIN" ]]; then
  echo "=== [Rust rustls 原生 TLS 与脱敏连通性探针] ==="
  if [[ -z "$PY_BIN" ]]; then
    OUT_FILE="$HOME/Desktop/StarMap_EightSleep_诊断报告_$(date +%Y%m%d_%H%M%S).json"
    "$RUST_BIN" --config "$CFG_PATH" diag eight-sleep | tee "$OUT_FILE"
    command -v open >/dev/null 2>&1 && open -R "$OUT_FILE" || true
    exit 0
  fi
  "$RUST_BIN" --config "$CFG_PATH" diag eight-sleep || true
  echo ""
fi

if [[ -z "$PY_BIN" ]]; then
  echo "[ERROR] 未检测到 Rust ctds 引擎或 Python 3.9+ 运行时。" >&2
  exit 1
fi

exec "$PY_BIN" -B delivery/scripts/diag_eight_sleep.py "$@"
