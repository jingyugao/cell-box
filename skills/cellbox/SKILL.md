---
name: cellbox
description: 在当前项目的 Cellbox 远端沙箱执行命令。用于安装依赖、构建、测试、运行 CLI 或脚本、启动服务、验证 localhost 和排查 Web 预览。
---

当前项目已绑定一个远端沙箱。Agent 与沙箱共享项目文件，各自有独立的 HOME、进程、已安装工具和网络。项目命令使用 cellbox 提供的 OpenSandbox MCP，所有调用指定 `sandbox_id="project"`。执行命令用 `command_run`。工具按需加载时搜索 `cellbox` 或 `command_run`。

- 第一次执行省略 `working_directory`，用 `pwd` 确认远端工作目录。不要把 Agent 的 `/projects/<项目名>` 传给沙箱。后续路径基于远端返回的目录。文件操作用 `file_read`、`file_write` 等。
- Git 操作在远端使用原生 git，克隆私有仓库用 SSH 地址。项目密钥和已核验的主机公钥由运行环境提供。认证或主机校验失败时报告错误，不要输出私钥、关闭主机校验或改用本地凭证。
- Agent 内置系统工具在本地 Shell 直接用原名，如 `mysql`，无需 cb 前缀。用 `command -v mysql` 确认系统入口为 `/run/cellbox/bin/mysql`。远端同名命令仅使用沙箱自身环境。
- 调用其他 Skill 的 CLI 或脚本前，确认依赖和路径在沙箱中可用。本机 Skill 附件不一定在沙箱中。缺少资源时说明缺什么，不要复制凭证或退回本地运行。
- 前台命令检查 `exit_code` 和 `error`。连接中断后先确认结果，避免重复执行有副作用的命令。

## 启动并验证服务

用 `command_run` 直接启动服务，例如 `{"sandbox_id":"project","command":"npm run dev","background":true}`。保留返回的 `id`，作为后续调用的 `execution_id`。任务由远端 execd 管理，MCP 断开后可重连查询。沙箱重建或 execd 重启后需要重新确认。

用另一次 `command_run` 从沙箱内访问实际端口和路径，核对 HTTP 状态及响应内容。仅有 `running=true` 不能证明服务就绪。验证成功后给出可点击的 Markdown 链接，例如 [打开预览](http://127.0.0.1:3000/)，区分沙箱内验证和浏览器验证。

排查时用 `command_get_status` 查看状态，`command_get_logs` 读取输出，使用返回的 `cursor` 续读。需要停止时用 `command_interrupt` 并确认服务已关闭。

## 无 MCP 的终端环境

仅当客户端未提供 Cellbox MCP 且允许使用 Shell 时，在项目目录运行 `cellbox exec -- COMMAND [ARG ...]`。管道和重定向交给远端 Shell。参数可能出现在 URL 中，敏感内容通过标准输入传递。映射或远端执行失败时报告错误，不在 Agent 本机执行项目命令。
