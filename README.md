# Multi-AI Platform

Multi-AI Platform lets **ChatGPT**, **Gemini**, and **OpenClaw** discuss the same topic in one UI.

It uses:
- **FastAPI + WebSocket** for real-time orchestration
- **Playwright + Chrome CDP** for real browser automation (ChatGPT/Gemini)
- **OpenClaw CLI** for local OpenClaw responses
- **Telegram Bot API** for notifications and remote control

## Features

- Real mode with live responses from logged-in ChatGPT and Gemini browser sessions
- OpenClaw integration through local CLI (`openclaw` / `openclaw.cmd`)
- One-click connectivity self-check (`/api/self-check`)
- Multi-round interaction mode with final synthesis
- `@mention` routing in topic/follow-up (`@chatgpt @gemini @openclaw`)
- Reply cleanup to reduce noisy card fragments (weather/tool card artifacts)
- Telegram integration:
  - Save/test bot config from UI
  - Auto-send summary after conversation
  - Remote control via bot commands

## Project Structure

- `backend_real.py`: API server, WebSocket orchestration, Playwright automation, Telegram integration
- `index_real.html`: frontend UI (chat, self-check, Telegram config, follow-up)
- `start-fixed.bat`: recommended startup script (Windows)
- `fix-port.bat`: local port cleanup helper
- `requirements.txt`: Python dependencies

## Requirements

- Windows + Python 3.11+
- Google Chrome installed
- ChatGPT and Gemini accounts already logged in in debug Chrome
- OpenClaw CLI installed and available in `PATH` (for OpenClaw turns)

## Quick Start

```powershell
.\start-fixed.bat
```

Open: `http://localhost:8001`

## Real Mode Setup

1. Start with `start-fixed.bat` (it will start Chrome debug mode on port `9222` if needed).
2. In that debug Chrome profile, sign in to:
   - `https://chatgpt.com`
   - `https://gemini.google.com`
3. Click **Self-check** in the UI and confirm ChatGPT/Gemini are `ready`.

## Telegram Setup

In the left Telegram panel:
1. Enable Telegram
2. Fill bot token and chat ID
3. Save config
4. Test send

When **Notify on finish** is enabled, conversation summaries are sent automatically.

## Telegram Remote Commands

After backend starts, the bot can receive commands from your configured chat:

- `/help` - show command help
- `/status` - show real-mode connectivity status
- `/ask r=2 <topic>` - start a multi-round discussion
- `/followup <text>` - continue from the latest topic
- `/stop` - request stop (applies after current step finishes)
- `/reset` - clear remote session memory

Example:

```text
/ask r=2 nvda short-term target @chatgpt @gemini
/followup @openclaw combine previous points into an execution plan
```

## API Endpoints

- `GET /health`
- `GET /api/self-check`
- `GET /api/config/telegram`
- `POST /api/config/telegram`
- `POST /api/telegram/test`
- `WS /ws`

## Environment Variables

- `MULTI_AI_PORT` (default `8001`)
- `CHROME_CDP_URL` (default `http://127.0.0.1:9222`)
- `OPENCLAW_CLI_BIN` (default `openclaw`)
- `OPENCLAW_AGENT_ID` (default `main`)
- `OPENCLAW_TIMEOUT_SECONDS` (default `180`)
- `OPENCLAW_TIMEOUT_GRACE_SECONDS` (default `90`)
- `TELEGRAM_BOT_TOKEN` (optional fallback if not configured in UI)
- `TELEGRAM_CHAT_ID` (optional fallback if not configured in UI)

## Security Notes

- Keep `.telegram_config.json` local only (ignored by git).
- Do not commit real bot tokens or private chat IDs.
- If a token was exposed, rotate it immediately via BotFather.
