#!/usr/bin/env bash
# StarMap (CTDS) · 快速启动与后台常驻控制器（Rust 单文件引擎优先，自动兼容回退 Python）
# 双击直接启动后台静默数据采集并打开大屏；关闭窗口不会停止采集服务。
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"

CFG_PATH="$DIR/var/ctds-c01/config.json"

# 1. 优先使用编译就绪的原生 Rust 单文件引擎（零外部运行时依赖）
if [[ "${CTDS_ENGINE:-auto}" != "python" ]]; then
  for rust_cand in "$DIR/target/release/ctds" "$DIR/bin/ctds"; do
    if [[ -x "$rust_cand" ]]; then
      exec "$rust_cand" --config "$CFG_PATH" service "$@"
    fi
  done
fi

# 2. 若当前环境未包含预编译 Rust 二进制，自动回退 Python 3.9+ 控制器
PY_BIN=""
for cand in /opt/homebrew/bin/python3 /usr/local/bin/python3 "$(command -v python3 || true)" /usr/bin/python3; do
  if [[ -n "$cand" && -x "$cand" ]]; then
    if "$cand" -c 'import sys; raise SystemExit(0 if sys.version_info >= (3, 9) else 1)' 2>/dev/null; then
      PY_BIN="$cand"
      break
    fi
  fi
done

if [[ -z "$PY_BIN" ]]; then
  echo "[ERROR] 未找到 Rust ctds 二进制或 Python 3.9+ 运行环境，无法启动 StarMap 服务" >&2
  exit 1
fi

exec "$PY_BIN" -B delivery/scripts/service_control.py "$@"
