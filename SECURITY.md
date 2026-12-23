# 安全说明 / Security

本文客观说明 `muse-vx-ilink`（`1.4.0-shenfu.1`）的运行时行为、网络范围、凭证权限、代码边界与卸载方式。

## 运行时范围

- **核心能力**：通过腾讯官方 iLink / ClawBot 接口长轮询接收发给机器人的消息、按主人白名单过滤并写入本地队列、发送回复与媒体、执行健康检查与看门狗监控。
- **不会做的事**：
  - 不注入微信客户端，不读取主人的通讯录、朋友圈或其他聊天记录（协议本身仅能收到发给机器人的消息）。
  - 无遥测、无统计上报、无自更新下载（`version-check` / `update-to` 均为显式拒绝的空操作）。
  - 不创建系统级开机自启守护进程；所有定时驱动由 Muse hook 托管，随时可停用。

## 网络访问与动态地址约束

1. **固定官方端点**：
   - `https://ilinkai.weixin.qq.com`（iLink 协议接口）
   - `https://novac2c.cdn.weixin.qq.com`（微信媒体 CDN 默认地址）
2. **动态返回地址校验**：
   - 媒体下载（`full_url`）、媒体上传（`upload_full_url`）与登录跳转（`redirect`）可能使用服务端返回的动态地址。
   - 代码通过 `_validate_trusted_url()` 强制要求 `https://` 且目标主机属于腾讯域（`ilinkai.weixin.qq.com`、`novac2c.cdn.weixin.qq.com` 或 `.weixin.qq.com` / `.qq.com` / `.wechat.com`），拒绝 `http://`、`file://`、内网地址及非腾讯第三方域名。如现网确需追加特定官方区域 CDN 域名，仅可通过显式环境变量 `ILINK_EXTRA_TRUSTED_HOSTS` 放行。
3. **审查提示**：
   - 静态检索 `https://` 仅覆盖硬编码端点，完整审查应同时检查 `_validate_trusted_url()`、`download_media_item()`、`_upload_media()`、`_follow_login_redirect()` 与 `subprocess` 调用点（仅 `cmd_rollback` 的 `bash -n` 校验与离线健康检查使用参数数组调用，无 `shell=True`）。

## 凭证、状态文件与权限边界

- **凭证位置**：登录凭证位于 `$ILINK_DATA_DIR/session.json`（未设置 `ILINK_DATA_DIR` 时默认为 `bridge/data/session.json`）。**推荐将 `ILINK_DATA_DIR` 放在工作区之外的 `0700` 目录**（如 `~/.config/muse-vx-ilink/data`），避免误入代码备份、Git 或对话分享。
- **目录与文件权限**：
  - `$ILINK_DATA_DIR` 与 `media/` 按 `0700` 创建。
  - `session.json`、`owner.json`、`contacts.json`、`bind_state.json`、`send_ledger.json`、`quote_cache.json`、`delivery_pending.json`、`send_audit.jsonl`、`chatlog*.md`、下载媒体、二维码临时图均在创建时以 `0600` 写入（无先 `0644` 再 `chmod` 的窗口）。
  - hook 脚本启用 `umask 077`，本桥在 `$ILINK_HOOK_STATE_DIR` 下生成的队列与状态文件均为私有权限，不修改共享状态目录本身权限。
- **临时二维码清理**：扫码登录成功后自动删除 `$ILINK_DATA_DIR/qrcode.*`；二维码仅通过受控本人渠道展示，不转发给他人。
- **损坏文件保护（Fail-Closed）**：关键 JSON 状态文件损坏时，不会静默覆写清空；`owner.json` 损坏或为空时 `poll` 停止推进游标；`send_ledger.json` 损坏时带键发送中止。

## 首次绑定与消息输入边界

- **防抢绑**：常规 `poll` 永久按白名单拒绝陌生人；首次绑定仅在显式运行 `ilink.py bind` 的限时窗口内开放，**推荐新部署传入 `--code <一次性口令>`**，确认消息含口令才认领主人。
- **完整能力与输入区分**：微信端保留与 Muse 一致的完整工具能力；同时 worker 须区分「已确认主人直接发出的指令」与「引用/转发/附件/图片 OCR 等外部材料」，并在涉及外发、删改数据、付款等高危动作时沿用既有确认规则。陌生人账号仅记录在 `unknown_senders.json`，只能由主人在主聊天批准。

## 依赖清单

- 生产依赖（`bridge/requirements.txt`）：`cryptography>=41,<46`、`qrcode[pil]>=7.4,<9`。
- 测试依赖（`requirements-dev.txt`，仅离线测试按需安装）：`pytest>=8`。

## 完整卸载与清理

1. 停用并移除 Muse hook（`wechat-ilink-watch`、`wechat-ilink-watchdog`）。
2. 删除代码目录（如 `~/workspace/muse-vx-ilink`）与外置数据目录（如 `~/.config/muse-vx-ilink/data`，含凭证、媒体与聊天归档）。
3. 清理 `$ILINK_HOOK_STATE_DIR` 中本桥专属文件（`ilink-pending.json`、`ilink-processing.json`、`ilink-commit-pending.json`、`ilink-warm.json`、`ilink-heartbeat`、`ilink-watchdog-state.json`、`ilink-watchdog-off`、`ilink-*.lock`），不影响同目录其他 hook。
4. 在微信「我 → 设置 → 插件 → 微信 ClawBot」中解除绑定。
