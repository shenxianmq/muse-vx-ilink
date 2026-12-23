# Changelog

## 1.4.0-shenfu.1 (2026-12-23)

基于上游 `Afeng-ovo/muse-vx-ilink` `1.4.0`（commit `30110b9`）的全面可靠性、安全与跨平台修复版本。保持原有部署目录、`uv` venv、`ILINK_DATA_DIR`、`ILINK_HOOK_STATE_DIR` 与全部常用 CLI 命令向下兼容（升级无需重扫、无需重绑、无需清空历史账本）。

### P0 阻断级修复
- **补齐并加固缺失函数**：收编 `load_contacts` / `save_contacts`，增加 `_update_contacts` 进程锁与字段级合并，消除 `poll` 与 `typing` 并发覆盖与损坏覆写风险；补齐 `cmd_rollback` 缺失的 `_verify_python_source` / `_verify_shell_source` / `_copy_file` 并增加多文件替换失败补偿回滚。
- **队列独占认领与防覆盖（`ilink.py queue`）**：引入共享短锁（`ilink-queue.lock`）与 `claim_id` 租约校验（`status` / `enqueue` / `commit-pending` / `claim` / `merge` / `renew` / `complete` / `recover`），消除并发 worker 裸 `mv`/`rm` 覆盖 `ilink-processing.json`、超时回收覆盖新 `pending`、以及空 `{"msgs":[]}` 永久阻塞 `poll` 的问题。
- **消除 `pending` 与 `commit` 之间的崩溃窗口**：入队时将 `commit` 内嵌到 `ilink-pending.json` 一次性原子落盘，提交成功后再原子清除并开放认领；兼容补交旧版 `ilink-commit-pending.json`。
- **修复 `cmd_commit` 假成功**：`seen_ids.json` 或 `session.json` 损坏/写入失败时严格返回非零 `COMMIT_ERROR`，绝不再误报 `COMMIT_OK` 并删掉待提交账本。
- **`cmd_bind` 事务化与防吞消息**：反转落盘顺序（先 `bind_state.json` 再 `owner.json` 与 `contacts.json`），崩溃重跑可无缝补齐欢迎与提交；同批后续主人业务消息自动转入 `pending` 队列不丢失；新增可选 `--code <口令>` 防抢绑；删除已失效的第 4 条“订阅更新”欢迎语。
- **Owner 配置损坏/缺失 Fail-Closed**：`owner.json` 缺失、空白名单或损坏时，`poll` 返回 `NO_OWNER`/`OWNER_CORRUPT` 并停止推进游标，避免把主人消息误当陌生人提交丢弃。

### P1 可靠性、安全与体验优化
- **轮询容错与 `-14` 真退避**：识别非 0 业务错误码（不再误当成功清告警）；远端偶发断连单轮 1 次短随机退避重试；`-14` 真正按 30s→300s 退避且超窗后保持 `TOKEN_EXPIRED` 不回退；`typing` 正确识别 `-14`。
- **发送账本与 CLI 校验加固**：修复 stdin 正文以 `--`（如 `---`）开头被误拒；`--key` 缺值或未知参数严格报错（exit 2）不静默降级；前置本地校验挪到落账本之前不留孤儿意图；账本增加 `to`/`kind` 冲突检测（兼容旧版条目）；统一 `proactive` / `proactive-media` 无 token 回退条件；补齐 `status` 与 `version` 子命令。
- **媒体下载与清理安全**：分块有界读取防无 `Content-Length` OOM；修复 206 多段下载提前退出 bug；增加单媒体总时间预算；文件后缀正则消毒防路径穿越；动态 URL 强制校验 `https://` + 腾讯域白名单；`prune-media` 豁免活跃队列附件且 `quote_cache` 损坏时安全中止。
- **私有权限与状态隔离**：`_atomic_write` 创建临时文件即用目标私有权限（`0600`）且异常清理；数据/媒体目录 `0700`；hook 脚本加 `umask 077`；登录重扫自动清理二维码并隔离损坏 `session.json`；`delivery_pending` 加锁且单条损坏隔离；`rotate-chatlog` 加锁且仅归档严格早于当月记录。
- **跨平台 Hook 与看门狗升级**：`ilink-client.py` 改用 `sys.prefix` 判断 venv 兼容 `uv`；`ilink-watch.sh` 在无 `flock`/`timeout`（macOS）时自动降级到 Python `fcntl` 与内部 `--timeout`；`dry-run` 完全纯净；`typing` 异步不阻塞提交与唤醒；`ilink-warm-wait.sh` 不再继承死会话残留 `since` 且退出前校验 `waiter_id`；`health` 杜绝零主人假 `OK` 并优化 `shared-context.md` 显示；`watchdog` 同步覆盖提交/队列停滞。
- **文档与测试**：重写客观清晰的 `README.md` / `SECURITY.md` / `SKILL.md`；新增完整离线回归测试套件（`tests/`）与 `requirements-dev.txt`。
