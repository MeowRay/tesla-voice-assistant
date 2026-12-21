# Tesla Voice Assistant（自建特斯拉车载实时语音助手）

面向 Tesla `2026.26+` 座舱 `car-assist`（QUIC ALPN `assistant-v1`）的自建双模式中文语音助手，支持直接接入车机原生语音流、蓝牙实车控车、Home Assistant 智能家居与实时联网搜索。

## WX 交流群

用微信扫码加入 **TSL VOICE**，一起交流车机语音助手和蓝牙控车的部署与使用。

<img src="docs/images/wechat-group.png" alt="TSL VOICE 微信交流群二维码" width="300">

二维码在 2026 年 12 月 28 日前有效。

## 核心能力

- **OpenAI Realtime 实时端到端语音对话（主链路）**：Go QUIC 网关（`quic-gateway`）直连 OpenAI Realtime API，支持 `24 kHz` 双向流式音频、车机原生 `20ms` 帧/页 Ogg Opus 单向流播报、首包低延迟与 `reply_end` 回声门控。
- **离线 ASR + 流式 LLM + 多引擎 TTS 备用流水线**：Python 后端（`app`）内置 Vosk 中文离线识别、任意 OpenAI 兼容流式对话接口、可配置 TTS 引擎（`edge` / `melo` / `matcha-baker` / `matcha-zh-en` / `espeak`）以及浏览器调试与音色对比控制台。
- **实车蓝牙控车与实时车况查询（BLE）**：握手时自动从车机 mTLS 客户端证书 `CN` 提取 17 位 VIN，对接本地 BLE HTTP 代理（如扩展版 `TeslaBleHttpProxy`），支持空调/温度/座椅加热通风/方向盘加热/除霜/生物防御/保持宠物露营模式、车窗、前后备箱、锁车解锁、充电、哨兵、闪灯鸣笛、媒体播放与音量，以及电量续航（英里自动转公里）、四轮胎压、门窗锁车等实时状态查询；内置高危命令白名单隔离、行驶态安全拦截（基于 `vehicle_is_parked`）与敏感动作口头二次确认。
- **Home Assistant 白名单智能家居**：通过 `ha_devices.json` 声明白名单设备与别名，支持 REST API 与 MCP 双通道、门磁状态校验的幂等开关、冷却防抖与可选二次确认。
- **实时联网搜索（`web_search`）**：基于 Responses API `/v1/responses` + `web_search`，自动注入当前时间与车机上报定位城市 `ctx_city`，自动剥离 Markdown 链接与网址以适配车载播报，并支持主备端点自动回退。

## 目录结构

```text
.
├── quic-gateway/                 # Go QUIC 语音网关（UDP 18113，ALPN assistant-v1）
│   ├── cmd/server/
│   │   ├── main.go               # QUIC 监听、mTLS VIN 提取、控制流与音频流管理、/healthz
│   │   ├── realtime.go           # OpenAI Realtime 桥接、回声门控、工具调用编排
│   │   ├── ble_tools.go          # BLE 控车与车况工具 + 安全护栏（含单测）
│   │   ├── ha_tools.go           # Home Assistant 白名单工具（含单测）
│   │   └── web_search.go         # Responses API 联网搜索主备客户端（含单测）
│   ├── cmd/client/main.go        # QUIC 联调客户端
│   ├── internal/protocol/        # car-assist 4 字节控制帧编解码
│   └── Dockerfile
├── app/                          # Python 语音后端（TCP 18765，WS /ws 与 Web 控制台）
│   ├── server.py                 # Vosk ASR + LLM + 多引擎 TTS + /healthz
│   ├── ble_tools.py              # Python 版蓝牙控车工具
│   ├── ha_tools.py               # Python 版 Home Assistant 工具
│   ├── web_search.py             # Python 版联网搜索工具
│   ├── client.py                 # WebSocket 联调客户端
│   ├── web/index.html            # Web 语音调试与 TTS 音色对比页
│   └── assets/example-question.wav
├── compose.yml                   # 双容器编排（tesla-voice-service + tesla-voice-quic）
├── Dockerfile                    # Python 后端镜像
├── requirements.txt
├── .env.example                  # 环境变量模板（运行密钥仅存本地 .env）
├── ha_devices.example.json       # Home Assistant 白名单设备示例
├── deploy/
│   ├── compose.override.example.yml
│   ├── certs/                    # 公共根 CA 参考（自建证书请自行生成）
│   └── nginx/                    # Nginx 反向代理参考配置
└── scripts/
    ├── deploy.sh                 # 本地单测校验 + SSH 同步部署脚本
    └── .deploy.env.example       # 部署目标配置模板（复制为 .deploy.env 使用）
```

## 快速开始

1. **准备配置与离线模型**
   ```bash
   cp .env.example .env
   chmod 600 .env
   # 编辑 .env 填写 REALTIME_API_KEY / LLM_API_KEY 及按需开启 BLE / HA / WEB_SEARCH

   # 如启用 Home Assistant 智能家居
   cp ha_devices.example.json ha_devices.json
   ```
   下载离线中文 Vosk 模型到 `./models/vosk-model-small-cn-0.22`（如需本地 sherpa-onnx TTS，将模型放至 `./models/tts/`）。

2. **准备 QUIC TLS 证书**
   将服务端证书链与私钥放到 `./certs/fullchain.pem` 和 `./certs/server.key`（或在 `.env` 指定 `QUIC_CERTS_DIR`）。

3. **启动服务**
   ```bash
   docker compose up -d --build
   ```

4. **检查健康状态**
   ```bash
   docker exec tesla-voice-quic curl -fsS http://127.0.0.1:18114/healthz
   docker exec tesla-voice-service python3 -c "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:18765/healthz').read().decode())"
   ```

## 本地测试与远端部署

```bash
# 运行全部 Go 单元测试与 Python 语法检查
./scripts/deploy.sh --test-only

# 如需部署到远端 Docker 主机
cp scripts/.deploy.env.example scripts/.deploy.env
# 编辑 scripts/.deploy.env 填写 TARGET_HOST / TARGET_DIR 后执行：
./scripts/deploy.sh
```

## 安全与免责声明

- 所有 API Key、Home Assistant Token 与 TLS 私钥仅存放在不入仓的 `.env` 及宿主机挂载路径中。
- 实车控车功能默认开启行驶态安全拦截与敏感动作口头二次确认；高危车辆管理接口（如删除钥匙、清除数据、远程启动、PIN/代客/家长控制、系统更新）在代码白名单层彻底屏蔽。
- 本项目仅供个人学习与实验研究，请遵守当地交通法规，切勿在驾驶过程中分心操作。

## License

[MIT](LICENSE)
