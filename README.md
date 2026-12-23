# muse-vx-ilink (v1.4.0-shenfu.1)

把 Muse 接入微信的开源桥接工具，走腾讯官方 iLink / ClawBot 协议（不注入微信客户端，不依赖挂机号）。

- 本仓库地址：`https://github.com/shenxianmq/muse-vx-ilink`（独立维护新仓，后续更新以本仓库为准）
- 上游致谢与基线：`Afeng-ovo/muse-vx-ilink`（MIT，`1.4.0` / commit `30110b9`）
- 当前维护版本：`1.4.0-shenfu.1`（变更详情见 [CHANGELOG.md](CHANGELOG.md)）

## 前置条件

- 微信账号已开通 ClawBot（微信「我 → 设置 → 插件 → 微信 ClawBot」可见入口）。
- Python 3.10+、系统已安装 `jq`（hook 脚本依赖）。
- 支持 Linux 与 macOS（无 GNU `flock`/`timeout` 时，hook 脚本自动回退到 Python `fcntl.flock` 与内部超时控制）。

## 架构概览

```text
微信 ClawBot / iLink
   │ getupdates 长轮询
   ▼
ilink-watch.sh (每 5s hook 预筛，空消息零 LLM 额度)
   │ ilink.py poll -> queue enqueue/commit-pending
   ▼
~/hooks/state/ilink-pending.json -> ilink-processing.json (带 claim_id 租约锁)
   │ wake
   ▼
Muse Worker（完整能力，不降级） -> ilink.py send / proactive / media / typing
   │
   ▼
ilink-warm-wait.sh（可选热态守候）
```

## 快速部署（推荐整仓 + 外置凭证目录）

推荐将凭证与运行数据放在工作区之外的 `0700` 目录（如 `~/.config/muse-vx-ilink/data`），避免进入项目备份或分享包：

```bash
# 1. 安装依赖（推荐使用 uv，亦可 python3 -m venv）
cd ~/workspace/muse-vx-ilink/bridge
uv venv venv
uv pip install --python venv/bin/python -r requirements.txt

# 2. 导出目录环境变量
export ILINK_DATA_DIR="$HOME/.config/muse-vx-ilink/data"
export ILINK_HOOK_STATE_DIR="$HOME/hooks/state"
export ILINK_CLIENT="$HOME/workspace/muse-vx-ilink/bridge/ilink-client.py"
mkdir -p -m 700 "$ILINK_DATA_DIR" "$ILINK_HOOK_STATE_DIR"

# 3. 环境自检与版本确认
./venv/bin/python ilink.py version
./venv/bin/python ilink.py preflight
```

后续扫码登录、主人绑定（支持 `--code <一次性口令>` 防抢绑）、hook 接入、worker 队列契约与升级/卸载步骤详见 [SKILL.md](SKILL.md)；安全边界与网络范围见 [SECURITY.md](SECURITY.md)。

## 离线测试

生产依赖仅 `cryptography` 与 `qrcode[pil]`（`bridge/requirements.txt`）；开发/测试依赖见 `requirements-dev.txt`：

```bash
bash -n bridge/examples/muse-hook/ilink-watch.sh
bash -n bridge/examples/muse-hook/ilink-warm-wait.sh
pytest -q
```
