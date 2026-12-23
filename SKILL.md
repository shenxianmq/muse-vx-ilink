---
name: muse-vx-ilink
description: 把 Muse 接入微信（腾讯官方 iLink / ClawBot 协议，v1.4.0-shenfu.1）：部署、绑定主人、长轮询收消息与回复、队列认领、主动推送、健康检查与故障处理。
---

# muse-vx-ilink：Muse 接入微信（v1.4.0-shenfu.1）

把 Muse 接入微信：主人在微信里发消息，Muse 收取并回复；Muse 也能主动往微信推送简报和提醒。微信入口保持与 Muse 一致的完整能力，不降级。

## 部署布局（兼容小思现有结构）

- 代码目录：`~/workspace/muse-vx-ilink/`（核心在 `bridge/ilink.py`、`bridge/ilink-client.py`，venv 在 `bridge/venv`）。
- 外置数据/凭证目录（`0700`，放在 workspace 外）：`~/.config/muse-vx-ilink/data/`，通过 `ILINK_DATA_DIR` 指定。
- Hook 状态目录：`~/hooks/state/`，通过 `ILINK_HOOK_STATE_DIR` 指定（兼容旧变量名 `ILINK_HOOK_STATE`）。
- 推荐环境变量：
  ```bash
  export ILINK_DATA_DIR="$HOME/.config/muse-vx-ilink/data"
  export ILINK_HOOK_STATE_DIR="$HOME/hooks/state"
  export ILINK_CLIENT="$HOME/workspace/muse-vx-ilink/bridge/ilink-client.py"
  ```

## 首次部署步骤

1. **安装依赖与自检**：
   ```bash
   cd ~/workspace/muse-vx-ilink/bridge
   uv venv venv && uv pip install --python venv/bin/python -r requirements.txt
   ./venv/bin/python ilink.py version
   ./venv/bin/python ilink.py preflight
   ```
2. **扫码登录**：
   - 运行 `./venv/bin/python ilink.py qrcode` 生成二维码（图片落盘 `0600`），通过受控本人渠道请主人扫码，随后运行 `./venv/bin/python ilink.py login <qrcode>`（登录成功后自动清理临时二维码图片并清 `-14` 退避态）。
   - 单次查状态可用 `./venv/bin/python ilink.py status <qrcode>`。
3. **绑定主人**（新部署推荐带一次性口令防抢绑）：
   ```bash
   ./venv/bin/python ilink.py bind 600 --code <一次性口令>
   ```
   - 绑定采用事务化落盘（先 `bind_state.json` 再 `owner.json` → `contacts.json` → 欢迎消息 → `seen/cursor` 提交）。中途任何一步崩溃，直接重跑 `ilink.py bind` 即可从断点补齐。
   - 若同一批次中主人除绑定首条外还连发了业务消息，会自动转入 `ilink-pending.json` 不会丢失。
   - 已有主人账号的原地升级无需重跑绑定。
4. **接入驱动与看门狗 Hook**：
   - 驱动 hook（`wechat-ilink-watch`，每 5 秒）：包装脚本导出三个环境变量后 `exec bash ~/workspace/muse-vx-ilink/bridge/examples/muse-hook/ilink-watch.sh`。先用 `HATCH_HOOK_DRY_RUN=1` 验静默（dry-run 不写心跳/队列/状态），确认后启用。
   - 看门狗 hook（`wechat-ilink-watchdog`，每 15 分钟）：执行 `ilink.py watchdog`（同时监测心跳与队列/提交停滞）并顺带运行 `ilink.py rotate-chatlog`。
   - **串行切换原则**：严禁两个轮询入口同时消费同一登录会话；升级替换时先停旧 hook、确认无在途 `processing` 或保留队列后再启新 hook。

## Worker 回复契约（严禁裸 `mv`/`rm` 队列文件）

每次被 `new_wechat_messages` / `pending_wechat_messages` 唤醒时，统一通过 `ilink.py queue` 操作队列（共享短文件锁 + `claim_id` 租约校验，彻底杜绝并发覆盖与误删）：

1. **独占认领**（严格区分正常无单/占锁与异常错误）：
   ```bash
   CLAIM=$(./venv/bin/python ilink.py queue claim)
   RC=$?
   if [ "$RC" -eq 2 ] || [ "$RC" -eq 3 ] || [ "$RC" -eq 4 ]; then
     # QUEUE_EMPTY(2) / QUEUE_BUSY(3) / QUEUE_UNCOMMITTED(4) -> 正常安静退出
     exit 0
   elif [ "$RC" -ne 0 ]; then
     # QUEUE_IO_ERROR 等真实故障：保留诊断并中止，不静默吞错
     echo "queue claim failed (rc=$RC): $CLAIM" >&2
     exit "$RC"
   fi
   CLAIM_ID="${CLAIM#CLAIMED:}"
   ```
   认领成功后从 `$ILINK_HOOK_STATE_DIR/ilink-processing.json` 读取 `.msgs` 与 `.batch_key`（结构化数据，注意区分主人指令与外部引用/转发材料）。
2. **长任务续租与 typing**：
   - 处理耗时超 60 秒时，每 ~60 秒调用 `ilink.py queue renew "$CLAIM_ID"` 续租；若返回 `CLAIM_MISMATCH`（exit 3），说明租约已被回收接管，**立即停止发送和收尾并退出**。
   - 同时每 ~30 秒刷新 `ilink.py typing <owner> start`。
3. **连发合并**：
   - 发送回复前调用 `ilink.py queue merge "$CLAIM_ID"`（最多复查 3 轮；遇 `CLAIM_MISMATCH` 立即停止退出），若返回 `MERGED:N`（N>0）则重读 `ilink-processing.json` 获取最新 `.msgs` 与更新后的 `.batch_key` 合并重组回复。
4. **带键发送**（务必使用 `ilink-processing.json` 中的 `.batch_key`）：
   - 文本：`ilink.py send <to> <ctx> - --key "$BATCH_KEY"`（正文走 stdin，支持 `---` / `--` 开头等合法文本；拆多气泡用 `-1`、`-2` 后缀；单条批次的 `batch_key` 即该条 `message_id`，合并批次自动生成覆盖全批的稳定键，彻底避免旧键吞新消息）。
   - 媒体：`ilink.py send-image|send-file|send-video <to> <ctx> <path> --key "${BATCH_KEY}-img1"`（**文字与媒体不可复用同一 key**，跨收件人/跨类型复用会触发 `LEDGER_KEY_CONFLICT`）。
   - 语音：入站优先用转写文本，无转写时读 `media_path` 音频文件；出站 iLink 渠道可能静默吞语音，优先发文字或可播放音频文件（`send-file`）。
   - **发送失败不盲目换 key 重试**；确需重试必须复用原 `--key` 以沿用同一 `client_id`。
5. **收尾与可选热态守候**：
   - 发完调用 `ilink.py typing <owner> stop`（忽略失败）与 `ilink.py queue complete "$CLAIM_ID"`（严格校验 `claim_id` 后删除 `processing`）。
   - 若启用热态守候，运行 `bash ~/workspace/muse-vx-ilink/bridge/examples/muse-hook/ilink-warm-wait.sh`：返回 `NEW_MESSAGES` 回到第 1 步认领；返回 `IDLE_TIMEOUT` / `TOTAL_CAP` 安静退出。可通过 `ILINK_WARM_IDLE=0` 关闭热态或按实测调小（如 `60/600`）。
6. **告警事件**：
   - `token_expired` / `poll_failing` / `recovered` / `stuck_alert` 不是主人消息，按运维事件在主聊天简报，恢复后报平安。

## 健康检查与维护命令

- `./venv/bin/python ilink.py health --offline`：仅查本地状态文件与队列完整性（不验证网络与在线 token）。
- `./venv/bin/python ilink.py health`：含 `getconfig` 在线探活；无主人或关键状态损坏返回 `verdict: BAD`（exit 2），缺少 `context_token` 或存在未提交批次等返回 `verdict: WARNINGS`（exit 1）。`shared-context.md` 为可选外部文件，未配置时不再报错或干扰。
- `./venv/bin/python ilink.py smoke-test [--no-send] [--to <owner>]`：输出检查范围摘要（passed / skipped / failed）。
- `./venv/bin/python ilink.py stats`：离线汇总当日发送、账本、引用缓存、媒体与队列情况。
- `./venv/bin/python ilink.py prune-media [--dry-run]`：按时间/容量清理媒体，自动豁免引用缓存与活跃队列中的附件；引用缓存损坏时安全中止。
- `./venv/bin/python ilink.py rollback [--hook-dir <dir>]`：从最新 `.bak-*` 校验后回滚（含 Python 语法校验、`bash -n` 校验与中途中止补偿恢复）。

## 故障与边界

- **偶发 `Remote end closed connection`**：`poll` 已内置单轮 1 次短退避重试，偶发中断自动消化不打扰；连续失败满 10 分钟才触发 `poll_failing` 告警。
- **`-14` token 观察与过期**：进入指数退避（30s→300s）观察 1 小时，满 1 小时后保持 `TOKEN_EXPIRED` 直至成功恢复或重新扫码（已绑定主人重扫无需重绑）。
- **幂等语义边界**：本地账本有效期 24 小时，尽最大努力避免重复发送并可审计追踪，但不承诺跨网络的严格 exactly-once。
