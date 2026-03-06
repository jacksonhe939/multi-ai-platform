"""
Multi-AI Chat backend (FastAPI + WebSocket + Playwright real-browser mode).
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from typing import Any, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel, Field

try:
    from playwright.async_api import Browser, Page, Playwright, async_playwright

    PLAYWRIGHT_AVAILABLE = True
except ImportError:
    Browser = Any  # type: ignore
    Page = Any  # type: ignore
    Playwright = Any  # type: ignore
    PLAYWRIGHT_AVAILABLE = False


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("multi-ai-chat")


APP_PORT = int(os.getenv("MULTI_AI_PORT", "8001"))
CHROME_CDP_URL = os.getenv("CHROME_CDP_URL", "http://127.0.0.1:9222")
MAX_HISTORY_ITEMS = 4
TELEGRAM_CONFIG_PATH = os.path.join(os.path.dirname(__file__), ".telegram_config.json")
OPENCLAW_CLI_BIN = os.getenv("OPENCLAW_CLI_BIN", "openclaw")
OPENCLAW_AGENT_ID = os.getenv("OPENCLAW_AGENT_ID", "main")
OPENCLAW_TIMEOUT_SECONDS = int(os.getenv("OPENCLAW_TIMEOUT_SECONDS", "180"))
OPENCLAW_TIMEOUT_GRACE_SECONDS = int(os.getenv("OPENCLAW_TIMEOUT_GRACE_SECONDS", "90"))
TELEGRAM_POLL_INTERVAL_SECONDS = max(2, int(os.getenv("TELEGRAM_POLL_INTERVAL_SECONDS", "4")))
TELEGRAM_POLL_TIMEOUT_SECONDS = max(5, int(os.getenv("TELEGRAM_POLL_TIMEOUT_SECONDS", "20")))

CHATGPT_INPUT_SELECTORS = [
    "#prompt-textarea",
    "div#prompt-textarea",
    "div[contenteditable='true'][role='textbox']",
    "textarea[placeholder*='message']",
    "textarea",
]
CHATGPT_REPLY_SELECTORS = [
    "article div[data-message-author-role='assistant'] div.markdown",
    "div[data-message-author-role='assistant'] div.markdown",
    "article div.markdown",
    "div.markdown",
    "div[data-message-author-role='assistant']",
]
CHATGPT_SEND_BUTTON_SELECTORS = [
    "button[data-testid='send-button']",
    "button[aria-label*='Send message']",
    "button[aria-label*='发送']",
]
CHATGPT_USER_MESSAGE_SELECTOR = "div[data-message-author-role='user']"

GEMINI_INPUT_SELECTORS = [
    "rich-textarea div[contenteditable='true']",
    "div[contenteditable='true'][role='textbox']",
    "textarea[aria-label*='Enter a prompt']",
    "textarea",
]
GEMINI_SEND_BUTTON_SELECTORS = [
    "button[aria-label*='Send']",
    "button[aria-label*='Submit']",
    "button[aria-label*='发送']",
    "button.send-button",
]
GEMINI_REPLY_SELECTORS = [
    "model-response",
    "model-response .model-response-text",
    "model-response .markdown",
    "message-content .markdown",
    ".model-response-text",
    "message-content",
]
GEMINI_ANSWER_NOW_BUTTON_SELECTORS = [
    "button:has-text('Answer now')",
    "button:has-text('立即回答')",
    "button:has-text('马上回答')",
]

NOISE_LINE_PATTERNS = [
    re.compile(r"^-?\d+°$", re.IGNORECASE),
    re.compile(r"^-?\d+\s*(am|pm)$", re.IGNORECASE),
    re.compile(r"^(mon|tue|wed|thu|fri|sat|sun)$", re.IGNORECASE),
    re.compile(r"^(monday|tuesday|wednesday|thursday|friday|saturday|sunday)$", re.IGNORECASE),
    re.compile(r"^(mon|tue|wed|thu|fri|sat|sun).{0,16}•.{0,24}$", re.IGNORECASE),
    re.compile(r"^(temperature|give feedback|sources|c / f)$", re.IGNORECASE),
    re.compile(r"^(precipitation|wind|humidity|uv index|light rain|rain|cloudy|snow|sunny|°c|°f|c|f)$", re.IGNORECASE),
]

AI_CHATGPT = "ChatGPT"
AI_GEMINI = "Gemini"
AI_OPENCLAW = "OpenClaw"
REAL_AIS = {AI_CHATGPT, AI_GEMINI}
ALL_AIS = [AI_CHATGPT, AI_GEMINI, AI_OPENCLAW]
AI_FLAG_KEYS = (
    (AI_CHATGPT, "use_chatgpt"),
    (AI_GEMINI, "use_gemini"),
    (AI_OPENCLAW, "use_openclaw"),
)

MENTION_RE = re.compile(r"@([a-zA-Z][a-zA-Z0-9_-]*)")
MENTION_TO_AI = {
    "chatgpt": AI_CHATGPT,
    "gpt": AI_CHATGPT,
    "gemini": AI_GEMINI,
    "openclaw": AI_OPENCLAW,
    "claw": AI_OPENCLAW,
    "open-claw": AI_OPENCLAW,
}


class ConversationRequest(BaseModel):
    topic: str
    use_chatgpt: bool = True
    use_gemini: bool = True
    use_openclaw: bool = True
    rounds: int = 3


class TelegramConfigUpdate(BaseModel):
    enabled: bool = False
    bot_token: str = Field(default="", max_length=512)
    chat_id: str = Field(default="", max_length=128)


class TelegramTestRequest(BaseModel):
    text: str = Field(default="Multi-AI Chat Telegram test message.")
    enabled: Optional[bool] = None
    bot_token: str = Field(default="", max_length=512)
    chat_id: str = Field(default="", max_length=128)


app = FastAPI(title="Multi-AI Chat (Real AI)", version="4.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

active_connections: set[WebSocket] = set()
browser_init_lock = asyncio.Lock()

playwright_driver: Optional[Playwright] = None
browser_instance: Optional[Browser] = None
chatgpt_page: Optional[Page] = None
gemini_page: Optional[Page] = None
gemini_conversation_url: Optional[str] = None
browser_last_error: Optional[str] = None

openclaw_session_id: Optional[str] = None
openclaw_last_error: Optional[str] = None
openclaw_cli_resolved: Optional[str] = None
session_states: dict[int, dict[str, Any]] = {}
orchestration_lock = asyncio.Lock()

telegram_poll_task: Optional[asyncio.Task] = None
telegram_poll_stop = asyncio.Event()
telegram_update_offset = 0
telegram_backlog_skipped = False
telegram_command_state: dict[str, Any] = {
    "topic": "",
    "history": [],
    "ai_order": [AI_CHATGPT, AI_GEMINI, AI_OPENCLAW],
    "interaction_mode": True,
    "browser_ready": False,
}
telegram_command_lock = asyncio.Lock()
telegram_stop_requested = False


def now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")


def _ws_key(websocket: WebSocket) -> int:
    return id(websocket)


def _extract_mentions(text: str, allowed: Optional[list[str]] = None) -> list[str]:
    allowed_set = set(allowed) if allowed else None
    mentions: list[str] = []
    for match in MENTION_RE.finditer(text or ""):
        alias = match.group(1).lower()
        ai_name = MENTION_TO_AI.get(alias)
        if not ai_name:
            continue
        if allowed_set is not None and ai_name not in allowed_set:
            continue
        if ai_name not in mentions:
            mentions.append(ai_name)
    return mentions


def _strip_mentions(text: str) -> str:
    cleaned = MENTION_RE.sub("", text or "")
    cleaned = re.sub(r"\s{2,}", " ", cleaned)
    return cleaned.strip()


def _coerce_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    lowered = str(value).strip().lower()
    if lowered in {"1", "true", "yes", "y", "on"}:
        return True
    if lowered in {"0", "false", "no", "n", "off", ""}:
        return False
    return default


def _has_explicit_ai_flags(data: dict[str, Any]) -> bool:
    return any(flag_key in data for _, flag_key in AI_FLAG_KEYS)


def _build_ai_order_from_flags(data: dict[str, Any], default_flags: Optional[dict[str, bool]] = None) -> list[str]:
    if default_flags is None:
        default_flags = {ai_name: True for ai_name, _ in AI_FLAG_KEYS}

    enabled_flags: dict[str, bool] = {}
    for ai_name, flag_key in AI_FLAG_KEYS:
        enabled_flags[ai_name] = _coerce_bool(data.get(flag_key), default_flags.get(ai_name, True))
    return [ai_name for ai_name, _ in AI_FLAG_KEYS if enabled_flags.get(ai_name, False)]


def _mask_secret(secret: str) -> str:
    if not secret:
        return ""
    if len(secret) <= 8:
        return "*" * len(secret)
    return f"{secret[:4]}{'*' * (len(secret) - 8)}{secret[-4:]}"


def _default_telegram_config() -> dict[str, Any]:
    return {
        "enabled": False,
        "bot_token": os.getenv("TELEGRAM_BOT_TOKEN", "").strip(),
        "chat_id": os.getenv("TELEGRAM_CHAT_ID", "").strip(),
    }


def _load_telegram_config() -> dict[str, Any]:
    cfg = _default_telegram_config()
    if not os.path.exists(TELEGRAM_CONFIG_PATH):
        return cfg
    try:
        with open(TELEGRAM_CONFIG_PATH, "r", encoding="utf-8-sig") as f:
            disk = json.load(f)
        cfg["enabled"] = bool(disk.get("enabled", cfg["enabled"]))
        cfg["bot_token"] = str(disk.get("bot_token", cfg["bot_token"])).strip()
        cfg["chat_id"] = str(disk.get("chat_id", cfg["chat_id"])).strip()
    except Exception as exc:
        logger.warning("Failed to load Telegram config: %s", exc)
    return cfg


def _save_telegram_config(cfg: dict[str, Any]) -> None:
    payload = {
        "enabled": bool(cfg.get("enabled", False)),
        "bot_token": str(cfg.get("bot_token", "")).strip(),
        "chat_id": str(cfg.get("chat_id", "")).strip(),
    }
    with open(TELEGRAM_CONFIG_PATH, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)


telegram_config: dict[str, Any] = _load_telegram_config()


async def _send_telegram_message(
    text: str,
    config_override: Optional[dict[str, Any]] = None,
    *,
    ignore_enabled: bool = False,
) -> tuple[bool, str]:
    effective = {
        "enabled": bool(telegram_config.get("enabled", False)),
        "bot_token": str(telegram_config.get("bot_token", "")).strip(),
        "chat_id": str(telegram_config.get("chat_id", "")).strip(),
    }
    if config_override:
        if "enabled" in config_override:
            effective["enabled"] = bool(config_override["enabled"])
        if "bot_token" in config_override:
            token_override = str(config_override["bot_token"]).strip()
            if token_override:
                effective["bot_token"] = token_override
        if "chat_id" in config_override:
            chat_override = str(config_override["chat_id"]).strip()
            if chat_override:
                effective["chat_id"] = chat_override

    token = effective["bot_token"]
    chat_id = effective["chat_id"]
    enabled = bool(effective["enabled"])

    if not enabled and not ignore_enabled:
        return False, "Telegram integration is disabled."
    if not token or not chat_id:
        return False, "Missing Telegram bot token or chat id."

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = urllib.parse.urlencode({"chat_id": chat_id, "text": text}).encode("utf-8")

    def _do_request() -> tuple[bool, str]:
        req = urllib.request.Request(url, data=payload, method="POST")
        req.add_header("Content-Type", "application/x-www-form-urlencoded")
        try:
            with urllib.request.urlopen(req, timeout=12) as resp:
                body = resp.read().decode("utf-8", errors="ignore")
            parsed = json.loads(body)
            if parsed.get("ok"):
                return True, "Telegram message sent."
            return False, f"Telegram API error: {parsed.get('description', 'unknown error')}"
        except urllib.error.URLError as exc:
            return False, f"Telegram network error: {exc}"
        except Exception as exc:
            return False, f"Telegram send failed: {exc}"

    return await asyncio.to_thread(_do_request)


def _chunk_text_for_telegram(text: str, max_chars: int = 3500) -> list[str]:
    clean = (text or "").strip()
    if not clean:
        return [""]
    if len(clean) <= max_chars:
        return [clean]

    chunks: list[str] = []
    current = ""
    for line in clean.splitlines():
        candidate = line if not current else f"{current}\n{line}"
        if len(candidate) <= max_chars:
            current = candidate
            continue
        if current:
            chunks.append(current)
            current = ""
        while len(line) > max_chars:
            chunks.append(line[:max_chars])
            line = line[max_chars:]
        current = line
    if current:
        chunks.append(current)
    return chunks or [clean[:max_chars]]


async def _send_telegram_chunks(
    text: str,
    config_override: Optional[dict[str, Any]] = None,
    *,
    ignore_enabled: bool = False,
) -> tuple[bool, str]:
    chunks = _chunk_text_for_telegram(text)
    total = len(chunks)
    for idx, chunk in enumerate(chunks, start=1):
        ok, detail = await _send_telegram_message(
            chunk,
            config_override=config_override,
            ignore_enabled=ignore_enabled,
        )
        if not ok:
            return False, f"{detail} (chunk {idx}/{total})"
    return True, ("Telegram message sent." if total == 1 else f"Telegram messages sent ({total} chunks).")


async def _send_telegram_to_chat(chat_id: str, text: str) -> tuple[bool, str]:
    return await _send_telegram_chunks(
        text,
        config_override={"chat_id": str(chat_id).strip()},
        ignore_enabled=True,
    )


def _telegram_get_updates_sync(token: str, offset: int, timeout_seconds: int, limit: int = 20) -> tuple[bool, list[dict[str, Any]], str]:
    token = (token or "").strip()
    if not token:
        return False, [], "Missing bot token."

    params = {
        "offset": str(offset),
        "timeout": str(timeout_seconds),
        "limit": str(limit),
        "allowed_updates": json.dumps(["message"]),
    }
    url = f"https://api.telegram.org/bot{token}/getUpdates?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=max(timeout_seconds + 6, 10)) as resp:
            body = resp.read().decode("utf-8", errors="ignore")
        parsed = json.loads(body)
        if not isinstance(parsed, dict) or not parsed.get("ok"):
            description = "unknown error"
            if isinstance(parsed, dict):
                description = str(parsed.get("description") or description)
            return False, [], f"Telegram API error: {description}"
        result = parsed.get("result", [])
        if not isinstance(result, list):
            return False, [], "Telegram API returned invalid result payload."
        normalized: list[dict[str, Any]] = [item for item in result if isinstance(item, dict)]
        return True, normalized, ""
    except urllib.error.URLError as exc:
        return False, [], f"Telegram network error: {exc}"
    except Exception as exc:
        return False, [], f"Telegram getUpdates failed: {exc}"


async def _telegram_get_updates(token: str, offset: int, timeout_seconds: int, limit: int = 20) -> tuple[bool, list[dict[str, Any]], str]:
    return await asyncio.to_thread(_telegram_get_updates_sync, token, offset, timeout_seconds, limit)


def _extract_json_object(raw: str) -> Optional[dict[str, Any]]:
    start = raw.find("{")
    end = raw.rfind("}")
    if start < 0 or end < 0 or end <= start:
        return None
    snippet = raw[start : end + 1]
    try:
        parsed = json.loads(snippet)
    except Exception:
        return None
    return parsed if isinstance(parsed, dict) else None


def _extract_openclaw_reply(stdout_text: str, stderr_text: str = "") -> tuple[str, Optional[str]]:
    data = _extract_json_object(stdout_text)
    if not data and stderr_text:
        data = _extract_json_object(stderr_text)
    if not data:
        return "", None

    payloads = data.get("payloads", [])
    texts: list[str] = []
    if isinstance(payloads, list):
        for payload in payloads:
            if isinstance(payload, dict):
                text = str(payload.get("text", "")).strip()
                if text:
                    texts.append(text)

    reply = "\n".join(texts).strip()
    session_id: Optional[str] = None
    meta = data.get("meta", {})
    if isinstance(meta, dict):
        agent_meta = meta.get("agentMeta", {})
        if isinstance(agent_meta, dict):
            raw_session_id = agent_meta.get("sessionId")
            if isinstance(raw_session_id, str) and raw_session_id.strip():
                session_id = raw_session_id.strip()
    return reply, session_id


def _resolve_openclaw_cli() -> Optional[str]:
    global openclaw_cli_resolved
    if openclaw_cli_resolved:
        return openclaw_cli_resolved

    explicit = OPENCLAW_CLI_BIN.strip()
    if explicit:
        found = shutil.which(explicit)
        if found:
            openclaw_cli_resolved = found
            return found
        if os.path.exists(explicit):
            openclaw_cli_resolved = explicit
            return explicit

    for name in ("openclaw", "openclaw.cmd"):
        found = shutil.which(name)
        if found:
            openclaw_cli_resolved = found
            return found

    appdata = os.getenv("APPDATA", "").strip()
    if appdata:
        for candidate_name in ("openclaw.cmd", "openclaw"):
            candidate = os.path.join(appdata, "npm", candidate_name)
            if os.path.exists(candidate):
                openclaw_cli_resolved = candidate
                return candidate

    return None


async def _check_openclaw_runtime() -> tuple[bool, str]:
    global openclaw_last_error

    cli_path = _resolve_openclaw_cli()
    if not cli_path:
        openclaw_last_error = f"'{OPENCLAW_CLI_BIN}' not found in PATH."
        return False, openclaw_last_error

    try:
        proc = await asyncio.create_subprocess_exec(
            cli_path,
            "--version",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=10)
    except asyncio.TimeoutError:
        openclaw_last_error = "openclaw --version timed out."
        return False, openclaw_last_error
    except Exception as exc:
        openclaw_last_error = f"Failed to run openclaw CLI: {exc}"
        return False, openclaw_last_error

    if proc.returncode != 0:
        openclaw_last_error = (stderr.decode("utf-8", errors="replace") or "Unknown CLI error").strip()
        return False, openclaw_last_error

    version = stdout.decode("utf-8", errors="replace").strip()
    openclaw_last_error = None
    return True, f"OpenClaw CLI ready (version {version})."


def _build_openclaw_prompt(
    topic: str,
    history: list[dict[str, str]],
    mode: str = "normal",
    direct_mention: bool = False,
) -> str:
    lines = [
        "You are OpenClaw in a multi-model discussion.",
        "Reply in concise Chinese and do not output system/meta text.",
        f"Topic: {topic.strip()}",
    ]
    if direct_mention:
        lines.append("The user directly mentioned you in this turn; prioritize that request.")
    if history:
        lines.append("Recent discussion:")
        for item in history[-4:]:
            ai_name = item.get("ai", "Unknown")
            content = " ".join(item.get("content", "").split())
            lines.append(f"- {ai_name}: {content[:180]}")
    if mode == "synthesis":
        lines.append("Provide final answer with sections: ?? / ?? / ????.")
    else:
        lines.append("Respond in one compact paragraph and interact with prior model points.")
    return "\n".join(lines)


async def _run_openclaw_agent(prompt: str) -> tuple[bool, str]:
    global openclaw_session_id, openclaw_last_error

    cli_path = _resolve_openclaw_cli()
    if not cli_path:
        openclaw_last_error = f"'{OPENCLAW_CLI_BIN}' command not found."
        return False, openclaw_last_error

    # Keep prompt single-line to avoid argument parsing issues with .cmd launchers on Windows.
    safe_prompt = " ".join(prompt.split())

    args = [
        cli_path,
        "agent",
        "--local",
        "--json",
        "--timeout",
        str(OPENCLAW_TIMEOUT_SECONDS),
        "--message",
        safe_prompt,
    ]
    if openclaw_session_id:
        args.extend(["--session-id", openclaw_session_id])
    else:
        args.extend(["--agent", OPENCLAW_AGENT_ID])

    wait_timeout = OPENCLAW_TIMEOUT_SECONDS + OPENCLAW_TIMEOUT_GRACE_SECONDS
    stdout = b""
    stderr = b""
    try:
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=wait_timeout)
    except asyncio.TimeoutError:
        if "proc" in locals() and proc.returncode is None:
            proc.kill()
        if "proc" in locals():
            try:
                stdout, stderr = await proc.communicate()
            except Exception:
                stdout, stderr = b"", b""

        stdout_text = stdout.decode("utf-8", errors="replace").strip()
        stderr_text = stderr.decode("utf-8", errors="replace").strip()
        reply, session_id = _extract_openclaw_reply(stdout_text, stderr_text)
        if reply:
            if session_id:
                openclaw_session_id = session_id
            openclaw_last_error = None
            return True, reply

        openclaw_last_error = f"OpenClaw response timed out after {wait_timeout}s."
        return False, openclaw_last_error
    except Exception as exc:
        openclaw_last_error = f"Failed running OpenClaw CLI: {exc}"
        return False, openclaw_last_error

    stdout_text = stdout.decode("utf-8", errors="replace").strip()
    stderr_text = stderr.decode("utf-8", errors="replace").strip()

    reply, session_id = _extract_openclaw_reply(stdout_text, stderr_text)
    if reply:
        if session_id:
            openclaw_session_id = session_id
        if proc.returncode != 0:
            logger.warning("OpenClaw exited with code %s but returned a valid text payload.", proc.returncode)
        openclaw_last_error = None
        return True, reply

    if proc.returncode != 0:
        openclaw_last_error = stderr_text or stdout_text or f"Exit code {proc.returncode}"
        return False, openclaw_last_error

    openclaw_last_error = "OpenClaw returned non-JSON output."
    return False, openclaw_last_error


def _is_browser_connected() -> bool:
    if browser_instance is None:
        return False
    checker = getattr(browser_instance, "is_connected", None)
    if callable(checker):
        try:
            return bool(checker())
        except Exception:
            return True
    return True


async def _reset_browser_state() -> None:
    global playwright_driver, browser_instance, chatgpt_page, gemini_page, gemini_conversation_url

    chatgpt_page = None
    gemini_page = None
    gemini_conversation_url = None
    browser_instance = None

    if playwright_driver is not None:
        try:
            await playwright_driver.stop()
        except Exception:
            logger.debug("Failed to stop playwright driver cleanly", exc_info=True)
        finally:
            playwright_driver = None


async def _refresh_known_pages() -> None:
    global chatgpt_page, gemini_page, gemini_conversation_url

    if browser_instance is None:
        return

    chatgpt_page = None
    gemini_page = None

    for context in browser_instance.contexts:
        for page in reversed(context.pages):
            url = page.url.lower()
            if chatgpt_page is None and ("chatgpt.com" in url or "chat.openai.com" in url):
                chatgpt_page = page
            if gemini_page is None and "gemini.google.com" in url:
                gemini_page = page
                if "/app" in url and not _is_login_url(url):
                    gemini_conversation_url = page.url


async def ensure_browser_ready() -> bool:
    global playwright_driver, browser_instance, browser_last_error

    if not PLAYWRIGHT_AVAILABLE:
        browser_last_error = "Playwright is not installed."
        return False

    if _is_browser_connected():
        return True

    async with browser_init_lock:
        if _is_browser_connected():
            return True

        try:
            if playwright_driver is None:
                playwright_driver = await async_playwright().start()
            browser_instance = await playwright_driver.chromium.connect_over_cdp(CHROME_CDP_URL, timeout=6000)
            await _refresh_known_pages()
            browser_last_error = None
            logger.info("Connected to Chrome CDP at %s", CHROME_CDP_URL)
            return True
        except Exception as exc:
            browser_last_error = str(exc)
            logger.warning("Failed to connect Chrome CDP (%s): %s", CHROME_CDP_URL, exc)
            await _reset_browser_state()
            return False


async def _query_first(page: Page, selectors: list[str], wait_ms: int = 0) -> Optional[Any]:
    for selector in selectors:
        if wait_ms > 0:
            try:
                await page.wait_for_selector(selector, state="attached", timeout=wait_ms)
            except Exception:
                pass
        try:
            el = await page.query_selector(selector)
            if el is not None:
                return el
        except Exception:
            continue
    return None


def _is_noise_line(line: str) -> bool:
    stripped = line.strip()
    if not stripped:
        return False
    if len(stripped) <= 2 and not any(ch.isalpha() or "\u4e00" <= ch <= "\u9fff" for ch in stripped):
        return True
    for pattern in NOISE_LINE_PATTERNS:
        if pattern.fullmatch(stripped):
            return True
    if stripped.lower().startswith("toronto, on"):
        return True
    if re.fullmatch(r"^-?\d+\s*$", stripped):
        return True
    if re.fullmatch(r"^-?\d+\D{0,3}$", stripped):
        return True
    if re.fullmatch(r"^-?\d+\s*/\s*-?\d+\D*$", stripped):
        return True
    if any(ch.isdigit() for ch in stripped) and not any(ch.isalpha() or "\u4e00" <= ch <= "\u9fff" for ch in stripped):
        if len(stripped) <= 8:
            return True
    return False


def _cleanup_reply_text(raw: str) -> str:
    text = raw.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not text:
        return ""

    original_lines = [line.strip() for line in text.split("\n")]
    filtered_lines: list[str] = []
    seen_lines: set[str] = set()

    for line in original_lines:
        line = re.sub(r"\s+", " ", line).strip()
        if not line:
            continue
        upper_line = line.upper()
        if upper_line in {"°C", "°F", "?C", "?F", "C", "F"}:
            continue
        if re.match(r"^(Mon|Tue|Wed|Thu|Fri|Sat|Sun|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)\b", line, re.IGNORECASE):
            if len(line) < 42 and " in " not in line.lower():
                continue
        if "Google Weather" in line:
            parts = line.split("Google Weather", 1)
            line = parts[1].strip() if len(parts) > 1 else ""
            if not line:
                continue
        if re.search(r"\b(High|Low|Precip)\s*:", line) and len(line) < 140:
            continue
        if re.match(r"^(Mon|Tue|Wed|Thu|Fri|Sat|Sun|Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday)\b.*°", line, re.IGNORECASE):
            continue
        if ("°C" in line and "°F" in line) and len(line) < 120:
            continue
        if _is_noise_line(line):
            continue
        if line in seen_lines and len(line) < 30:
            continue
        filtered_lines.append(line)
        seen_lines.add(line)

    if not filtered_lines:
        return text

    candidate = "\n".join(filtered_lines)
    candidate = re.sub(r"\n{3,}", "\n\n", candidate).strip()

    return candidate


def _score_reply_candidate(text: str) -> int:
    if not text:
        return -9999
    lines = [line for line in text.splitlines() if line.strip()]
    noise_lines = sum(1 for line in lines if _is_noise_line(line))
    alpha_like = sum(1 for ch in text if ch.isalpha() or "\u4e00" <= ch <= "\u9fff")
    score = alpha_like + (len(text) // 5) - (noise_lines * 18)
    if len(lines) > 28:
        score -= 80
    return score


async def _latest_text(page: Page, selectors: list[str]) -> str:
    best_text = ""
    best_score = -9999

    for selector in selectors:
        try:
            elements = await page.query_selector_all(selector)
        except Exception:
            continue

        for element in elements[-5:]:
            try:
                raw = (await element.inner_text()).strip()
            except Exception:
                continue
            cleaned = _cleanup_reply_text(raw)
            score = _score_reply_candidate(cleaned)
            if score > best_score:
                best_score = score
                best_text = cleaned

    return best_text


async def _wait_for_new_text(
    page: Page,
    selectors: list[str],
    previous_text: str,
    previous_count: int = -1,
    timeout_seconds: int = 75,
) -> str:
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while asyncio.get_running_loop().time() < deadline:
        current = await _latest_text(page, selectors)
        current_count = await _max_selector_count(page, selectors)
        if current and previous_count >= 0 and current_count > previous_count:
            return current
        if current and current != previous_text:
            return current
        await asyncio.sleep(1.2)
    return ""


async def _wait_for_stable_new_text(
    page: Page,
    selectors: list[str],
    previous_text: str,
    previous_count: int = -1,
    timeout_seconds: int = 75,
    stable_seconds: float = 2.2,
    poll_seconds: float = 0.9,
) -> str:
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    last_candidate = ""
    stable_since: Optional[float] = None

    while asyncio.get_running_loop().time() < deadline:
        current = await _latest_text(page, selectors)
        current_count = await _max_selector_count(page, selectors)
        has_new_reply = bool(
            current
            and (
                (previous_count >= 0 and current_count > previous_count)
                or current != previous_text
            )
        )
        if has_new_reply:
            now = asyncio.get_running_loop().time()
            if current != last_candidate:
                last_candidate = current
                stable_since = now
            elif stable_since is not None and (now - stable_since) >= stable_seconds:
                return current
        await asyncio.sleep(poll_seconds)

    return last_candidate


async def _latest_text_recent(page: Page, selectors: list[str], tail: int = 6) -> str:
    for selector in selectors:
        try:
            elements = await page.query_selector_all(selector)
        except Exception:
            continue
        for element in reversed(elements[-tail:]):
            try:
                raw = (await element.inner_text()).strip()
            except Exception:
                continue
            cleaned = _cleanup_reply_text(raw)
            if cleaned:
                return cleaned
    return ""


def _is_gemini_pending_text(text: str) -> bool:
    compact = " ".join((text or "").split()).strip()
    if not compact:
        return True
    lowered = compact.lower()
    if lowered in {"answer now", "立即回答", "马上回答"}:
        return True
    pending_prefixes = (
        "reviewing ",
        "thinking",
        "analyzing",
        "processing",
        "drafting",
        "researching",
    )
    if any(lowered.startswith(prefix) for prefix in pending_prefixes):
        return True
    if "answer now" in lowered and len(lowered) <= 120:
        return True
    return False


def _is_gemini_invalid_reply(text: str) -> bool:
    lowered = " ".join((text or "").split()).strip().lower()
    if not lowered:
        return True
    return any(
        marker in lowered
        for marker in (
            "you stopped this response",
            "stopped this response",
            "response was stopped",
        )
    )


async def _click_gemini_answer_now(page: Page) -> bool:
    btn = await _query_first(page, GEMINI_ANSWER_NOW_BUTTON_SELECTORS, wait_ms=0)
    if btn is None:
        return False
    try:
        disabled_attr = await btn.get_attribute("disabled")
        if disabled_attr is not None:
            return False
        await btn.click(timeout=1200)
        return True
    except Exception:
        return False


async def _wait_for_gemini_reply(
    page: Page,
    previous_text: str,
    previous_count: int = -1,
    timeout_seconds: int = 120,
) -> str:
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    last_candidate = ""
    stable_since: Optional[float] = None
    next_force_click = asyncio.get_running_loop().time() + 12.0
    invalid_seen_since: Optional[float] = None

    while asyncio.get_running_loop().time() < deadline:
        now = asyncio.get_running_loop().time()
        current = await _latest_text_recent(page, GEMINI_REPLY_SELECTORS)
        current_count = await _max_selector_count(page, GEMINI_REPLY_SELECTORS)
        has_new_reply = bool(
            current
            and (
                (previous_count >= 0 and current_count > previous_count)
                or current != previous_text
            )
        )
        if has_new_reply and _is_gemini_invalid_reply(current):
            if invalid_seen_since is None:
                invalid_seen_since = now
            elif (now - invalid_seen_since) >= 4.5:
                return ""
        else:
            invalid_seen_since = None

        if has_new_reply and (not _is_gemini_pending_text(current)) and (not _is_gemini_invalid_reply(current)):
            if current != last_candidate:
                last_candidate = current
                stable_since = now
            elif stable_since is not None and (now - stable_since) >= 2.2:
                return current

        if now >= next_force_click and "answer now" in (current or "").lower():
            await _click_gemini_answer_now(page)
            next_force_click = now + 10.0

        await asyncio.sleep(0.9)

    return last_candidate


async def _count_selector(page: Page, selector: str) -> int:
    try:
        return await page.locator(selector).count()
    except Exception:
        return 0


async def _max_selector_count(page: Page, selectors: list[str]) -> int:
    max_count = 0
    for selector in selectors:
        count = await _count_selector(page, selector)
        if count > max_count:
            max_count = count
    return max_count


async def _wait_for_user_message_sent(page: Page, previous_count: int, timeout_seconds: int = 8) -> bool:
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while asyncio.get_running_loop().time() < deadline:
        current = await _count_selector(page, CHATGPT_USER_MESSAGE_SELECTOR)
        if current > previous_count:
            return True
        await asyncio.sleep(0.35)
    return False


def _is_login_url(url: str) -> bool:
    lower = url.lower()
    return any(flag in lower for flag in ("login", "signin", "auth", "accounts.google.com"))


def _build_prompt(
    topic: str,
    history: list[dict[str, str]],
    role_name: str,
    mode: str = "normal",
    direct_mention: bool = False,
) -> str:
    topic_text = topic.strip()
    lines = [topic_text if topic_text else "Please answer the latest user request."]
    if history:
        lines.append("")
        lines.append("Recent discussion:")
        for item in history[-MAX_HISTORY_ITEMS:]:
            ai_name = item.get("ai", "Unknown")
            content = " ".join(item.get("content", "").split())
            lines.append(f"- {ai_name}: {content[:220]}")
    if direct_mention:
        lines.append("")
        lines.append("You are directly mentioned by the user in this turn. Prioritize this request.")
    lines.append("")
    lines.append("Output rules:")
    lines.append("1) Plain text only, no markdown tables, no tool cards.")
    lines.append("2) Keep it concrete and useful.")
    lines.append("3) React to previous AI points when relevant.")
    if mode == "synthesis":
        lines.append("4) Structure output as: Consensus / Key disagreement / Final recommendation.")
    else:
        lines.append("4) If asked for weather, summarize in 3-5 sentences.")
    lines.append("")
    lines.append(f"Reply as {role_name}.")
    return "\n".join(lines)


async def _get_or_open_page(ai_name: str) -> Optional[Page]:
    global chatgpt_page, gemini_page, gemini_conversation_url

    if not await ensure_browser_ready():
        return None

    await _refresh_known_pages()
    target_page = chatgpt_page if ai_name == AI_CHATGPT else gemini_page
    if target_page is not None:
        try:
            if not target_page.is_closed():
                if ai_name == AI_GEMINI:
                    page_url = target_page.url.lower()
                    if "gemini.google.com" in page_url and "/app" in page_url:
                        gemini_conversation_url = target_page.url
                return target_page
        except Exception:
            pass

    if browser_instance is None or not browser_instance.contexts:
        return None

    context = browser_instance.contexts[0]
    page = await context.new_page()
    if ai_name == AI_CHATGPT:
        await page.goto("https://chatgpt.com", wait_until="domcontentloaded")
        chatgpt_page = page
    else:
        target_url = gemini_conversation_url or "https://gemini.google.com/app"
        await page.goto(target_url, wait_until="domcontentloaded")
        gemini_page = page
    try:
        await page.wait_for_load_state("networkidle", timeout=7000)
    except Exception:
        pass
    await asyncio.sleep(1.0)
    return page


async def _fill_input_text(page: Page, input_box: Any, prompt: str) -> None:
    is_content_editable = False
    try:
        is_content_editable = bool(await input_box.evaluate("el => !!el.isContentEditable"))
    except Exception:
        is_content_editable = False

    await input_box.click()
    if is_content_editable:
        # Avoid typing Enter for multi-line prompts: Enter can submit/stop unexpectedly in Gemini.
        await input_box.evaluate(
            """(el, value) => {
                el.focus();
                if ("value" in el) {
                    el.value = value;
                } else {
                    el.textContent = value;
                }
                el.dispatchEvent(new Event("input", { bubbles: true }));
            }""",
            prompt,
        )
        return

    await input_box.fill(prompt)


async def _click_send_button(page: Page, selectors: list[str], wait_ms: int = 1400) -> bool:
    send_btn = await _query_first(page, selectors, wait_ms=wait_ms)
    if send_btn is None:
        return False
    try:
        disabled_attr = await send_btn.get_attribute("disabled")
        aria_disabled = (await send_btn.get_attribute("aria-disabled") or "").strip().lower()
        if disabled_attr is not None or aria_disabled == "true":
            return False
        await send_btn.click(timeout=1800)
        return True
    except Exception:
        return False


async def _fill_input_and_submit(
    page: Page,
    input_box: Any,
    prompt: str,
    send_button_selectors: list[str],
) -> None:
    await _fill_input_text(page, input_box, prompt)
    if await _click_send_button(page, send_button_selectors, wait_ms=1800):
        return
    try:
        await input_box.press("Enter")
    except Exception:
        await page.keyboard.press("Enter")


async def chat_with_chatgpt_real(
    topic: str,
    history: list[dict[str, str]],
    mode: str = "normal",
    direct_mention: bool = False,
) -> str:
    page = await _get_or_open_page(AI_CHATGPT)
    if page is None:
        return "Real ChatGPT is unavailable: Chrome debug session is not connected."

    if _is_login_url(page.url):
        return "ChatGPT is not logged in. Open chatgpt.com in debug Chrome and sign in first."

    prompt = _build_prompt(topic, history, AI_CHATGPT, mode=mode, direct_mention=direct_mention)
    input_box = await _query_first(page, CHATGPT_INPUT_SELECTORS, wait_ms=2200)
    if input_box is None:
        return "Could not find ChatGPT input box."

    previous_text = await _latest_text(page, CHATGPT_REPLY_SELECTORS)
    previous_user_count = await _count_selector(page, CHATGPT_USER_MESSAGE_SELECTOR)
    previous_reply_count = await _max_selector_count(page, CHATGPT_REPLY_SELECTORS)

    try:
        await _fill_input_and_submit(page, input_box, prompt, CHATGPT_SEND_BUTTON_SELECTORS)
    except Exception as exc:
        return f"ChatGPT send failed: {exc}"

    sent = await _wait_for_user_message_sent(page, previous_user_count, timeout_seconds=7)
    if not sent:
        send_btn = await _query_first(page, CHATGPT_SEND_BUTTON_SELECTORS, wait_ms=1200)
        if send_btn is not None:
            try:
                await send_btn.click()
            except Exception:
                pass
            sent = await _wait_for_user_message_sent(page, previous_user_count, timeout_seconds=6)

    if not sent:
        return "ChatGPT send failed: prompt was not submitted."

    reply = await _wait_for_new_text(
        page,
        CHATGPT_REPLY_SELECTORS,
        previous_text,
        previous_count=previous_reply_count,
        timeout_seconds=110,
    )
    if not reply:
        return "ChatGPT timed out waiting for response."
    return _cleanup_reply_text(reply)


async def chat_with_gemini_real(
    topic: str,
    history: list[dict[str, str]],
    mode: str = "normal",
    direct_mention: bool = False,
) -> str:
    global gemini_conversation_url

    page = await _get_or_open_page(AI_GEMINI)
    if page is None:
        return "Real Gemini is unavailable: Chrome debug session is not connected."

    if _is_login_url(page.url):
        return "Gemini is not logged in. Open gemini.google.com in debug Chrome and sign in first."
    if "gemini.google.com" in page.url.lower() and "/app" in page.url.lower():
        gemini_conversation_url = page.url

    prompt = _build_prompt(topic, history, AI_GEMINI, mode=mode, direct_mention=direct_mention)
    input_box = await _query_first(page, GEMINI_INPUT_SELECTORS, wait_ms=2200)
    if input_box is None:
        return "Could not find Gemini input box."

    previous_text = await _latest_text_recent(page, GEMINI_REPLY_SELECTORS)
    previous_reply_count = await _max_selector_count(page, GEMINI_REPLY_SELECTORS)

    try:
        await _fill_input_and_submit(page, input_box, prompt, GEMINI_SEND_BUTTON_SELECTORS)
    except Exception as exc:
        return f"Gemini send failed: {exc}"

    reply = await _wait_for_gemini_reply(page, previous_text, previous_count=previous_reply_count, timeout_seconds=125)
    if reply:
        if "gemini.google.com" in page.url.lower() and "/app" in page.url.lower():
            gemini_conversation_url = page.url
        return _cleanup_reply_text(reply)

    # Fallback: try pressing send button explicitly.
    send_btn = await _query_first(page, GEMINI_SEND_BUTTON_SELECTORS)
    if send_btn is not None:
        try:
            await send_btn.click()
        except Exception:
            pass
        reply = await _wait_for_gemini_reply(page, previous_text, previous_count=previous_reply_count, timeout_seconds=90)
        if reply:
            if "gemini.google.com" in page.url.lower() and "/app" in page.url.lower():
                gemini_conversation_url = page.url
            return _cleanup_reply_text(reply)

    return "Gemini timed out waiting for response."


async def chat_with_openclaw(
    topic: str,
    history: list[dict[str, str]],
    mode: str = "normal",
    direct_mention: bool = False,
) -> str:
    ready, detail = await _check_openclaw_runtime()
    if not ready:
        return f"OpenClaw is unavailable: {detail}"

    prompt = _build_openclaw_prompt(topic, history, mode=mode, direct_mention=direct_mention)
    ok, result = await _run_openclaw_agent(prompt)
    if not ok:
        return f"OpenClaw failed: {result}"
    return _cleanup_reply_text(result)


async def generate_ai_reply(
    ai_name: str,
    topic: str,
    history: list[dict[str, str]],
    browser_ready: bool,
    mode: str = "normal",
    direct_mention: bool = False,
) -> str:
    if ai_name == AI_OPENCLAW:
        return await chat_with_openclaw(topic, history, mode=mode, direct_mention=direct_mention)

    if ai_name in REAL_AIS and not browser_ready:
        return (
            f"{ai_name} is unavailable because real-browser mode is not connected. "
            f"Start Chrome with --remote-debugging-port=9222, sign in, then retry."
        )

    if ai_name == AI_CHATGPT:
        return await chat_with_chatgpt_real(topic, history, mode=mode, direct_mention=direct_mention)
    if ai_name == AI_GEMINI:
        return await chat_with_gemini_real(topic, history, mode=mode, direct_mention=direct_mention)
    return f"Unsupported AI: {ai_name}"


def _build_conversation_summary(topic: str, history: list[dict[str, str]]) -> str:
    lines = [
        "Multi-AI Chat finished.",
        f"Topic: {topic}",
        "",
    ]
    by_ai: dict[str, str] = {}
    for item in history:
        by_ai[item["ai"]] = item["content"]

    for ai_name in (AI_CHATGPT, AI_GEMINI, AI_OPENCLAW):
        if ai_name in by_ai:
            lines.append(f"{ai_name}: {by_ai[ai_name][:280]}")
    return "\n".join(lines).strip()


def _parse_telegram_command(raw_text: str) -> tuple[str, str]:
    text = (raw_text or "").strip()
    if not text:
        return "", ""
    if not text.startswith("/"):
        return "", text
    head, _, tail = text.partition(" ")
    command = head.split("@", 1)[0].strip().lower()
    return command, tail.strip()


def _telegram_help_text() -> str:
    return (
        "Multi-AI Chat 远程控制命令:\n"
        "/status - 查看 ChatGPT/Gemini/OpenClaw 连通状态\n"
        "/ask [r=轮数] 话题 - 启动讨论 (默认2轮)\n"
        "/followup 追问内容 - 基于上一轮继续讨论\n"
        "/stop - 请求停止当前远程任务\n"
        "/reset - 清空远程会话记忆\n"
        "\n"
        "示例:\n"
        "/ask r=2 nvda短期股价会涨到多少 @chatgpt @gemini\n"
        "/followup @openclaw 基于前两位观点给执行计划"
    )


async def _build_telegram_status_text() -> str:
    browser_ready = await ensure_browser_ready()
    lines = [
        f"模式: {'真实模式' if browser_ready else '演示模式'}",
        f"CDP: {CHROME_CDP_URL}",
    ]
    if browser_last_error:
        lines.append(f"浏览器错误: {browser_last_error}")

    for ai_name in (AI_CHATGPT, AI_GEMINI, AI_OPENCLAW):
        state = await _check_real_ai_state(ai_name)
        sign = "✅" if state.get("ok") else "❌"
        lines.append(f"{sign} {ai_name}: {state.get('status', 'unknown')}")
        details = str(state.get("details", "")).strip()
        if details:
            lines.append(f"   {details}")

    topic = str(telegram_command_state.get("topic", "")).strip()
    if topic:
        lines.extend(["", f"当前远程话题: {topic}", f"历史消息数: {len(telegram_command_state.get('history') or [])}"])
    return "\n".join(lines).strip()


async def _run_telegram_topic(chat_id: str, topic_raw: str, rounds: int = 2, interaction_mode: bool = True) -> None:
    global openclaw_session_id, telegram_stop_requested

    mention_targets = _extract_mentions(topic_raw)
    topic = _strip_mentions(topic_raw) or topic_raw
    rounds = max(1, min(10, int(rounds)))
    ai_order = list(ALL_AIS)
    if not topic.strip():
        await _send_telegram_to_chat(chat_id, "缺少话题。用法: /ask [r=轮数] 话题")
        return

    telegram_stop_requested = False
    await _send_telegram_to_chat(chat_id, f"已开始讨论: {topic}（{rounds}轮）")

    async with orchestration_lock:
        if AI_OPENCLAW in ai_order:
            openclaw_session_id = f"multi-ai-chat-tg-{int(datetime.now().timestamp())}"

        browser_ready = await ensure_browser_ready()
        history: list[dict[str, str]] = []
        total_steps = rounds * len(ai_order)
        step_index = 0

        if not browser_ready:
            details = browser_last_error or "No CDP endpoint found."
            await _send_telegram_to_chat(
                chat_id,
                "当前未连接真实浏览器，ChatGPT/Gemini会返回引导信息。\n"
                f"CDP: {CHROME_CDP_URL}\n错误: {details}",
            )

        interrupted = False
        for round_idx in range(1, rounds + 1):
            round_mentions = mention_targets if round_idx == 1 else []
            for ai_name in ai_order:
                if telegram_stop_requested:
                    interrupted = True
                    break
                turn_topic = _build_turn_topic(
                    topic,
                    ai_name,
                    round_idx,
                    rounds,
                    interaction_mode,
                    round_mentions,
                )
                reply = await generate_ai_reply(
                    ai_name,
                    turn_topic,
                    history,
                    browser_ready,
                    mode="normal",
                    direct_mention=ai_name in round_mentions,
                )
                step_index += 1
                history.append({"ai": ai_name, "content": reply})
                await _send_telegram_to_chat(
                    chat_id,
                    f"{ai_name} 第{round_idx}轮 ({step_index}/{total_steps})\n{reply}",
                )
            if interrupted:
                break

        if interaction_mode and not interrupted:
            synthesis_ai = _pick_synthesis_ai(ai_order, browser_ready)
            synthesis_topic = (
                f"Main topic: {topic}\n"
                "Please synthesize the multi-model discussion and output:\n"
                "1) Consensus\n2) Key disagreements\n3) Final actionable recommendation."
            )
            synthesis_text = await generate_ai_reply(
                synthesis_ai,
                synthesis_topic,
                history,
                browser_ready,
                mode="synthesis",
            )
            history.append({"ai": "Synthesis", "content": synthesis_text})
            await _send_telegram_to_chat(chat_id, f"Synthesis（{synthesis_ai}）\n{synthesis_text}")

        telegram_command_state["topic"] = topic
        telegram_command_state["history"] = history
        telegram_command_state["ai_order"] = ai_order
        telegram_command_state["interaction_mode"] = interaction_mode
        telegram_command_state["browser_ready"] = browser_ready

        summary = _build_conversation_summary(topic, history)
        if interrupted:
            await _send_telegram_to_chat(chat_id, "已收到 /stop，任务停止。以下是当前摘要：")
        await _send_telegram_to_chat(chat_id, summary)
        telegram_stop_requested = False


async def _run_telegram_followup(chat_id: str, followup_raw: str) -> None:
    global telegram_stop_requested

    topic = str(telegram_command_state.get("topic", "")).strip()
    if not topic:
        await _send_telegram_to_chat(chat_id, "当前没有进行中的主题。先用 /ask 开始。")
        return

    base_order = list(telegram_command_state.get("ai_order") or ALL_AIS)
    interaction_mode = bool(telegram_command_state.get("interaction_mode", True))
    mention_targets = _extract_mentions(followup_raw, base_order)
    followup_text = _strip_mentions(followup_raw) or followup_raw
    target_order = mention_targets if mention_targets else base_order
    history: list[dict[str, str]] = list(telegram_command_state.get("history") or [])

    telegram_stop_requested = False
    await _send_telegram_to_chat(chat_id, f"收到追问: {followup_raw}")

    async with orchestration_lock:
        browser_ready = await ensure_browser_ready()
        history.append({"ai": "User", "content": followup_raw})

        total_steps = len(target_order)
        step_index = 0
        interrupted = False
        for ai_name in target_order:
            if telegram_stop_requested:
                interrupted = True
                break
            turn_topic = _build_turn_topic(
                topic,
                ai_name,
                1,
                1,
                interaction_mode,
                mention_targets,
                followup_text=followup_text,
            )
            reply = await generate_ai_reply(
                ai_name,
                turn_topic,
                history,
                browser_ready,
                mode="normal",
                direct_mention=ai_name in mention_targets,
            )
            step_index += 1
            history.append({"ai": ai_name, "content": reply})
            await _send_telegram_to_chat(
                chat_id,
                f"{ai_name} 追问轮 ({step_index}/{total_steps})\n{reply}",
            )

        if interaction_mode and len(target_order) >= 2 and not interrupted:
            synthesis_ai = _pick_synthesis_ai(target_order, browser_ready)
            synthesis_topic = (
                f"Main topic: {topic}\n"
                f"User follow-up: {followup_text}\n"
                "Please synthesize the multi-model discussion and output:\n"
                "1) Consensus\n2) Key disagreements\n3) Final actionable recommendation."
            )
            synthesis_text = await generate_ai_reply(
                synthesis_ai,
                synthesis_topic,
                history,
                browser_ready,
                mode="synthesis",
            )
            history.append({"ai": "Synthesis", "content": synthesis_text})
            await _send_telegram_to_chat(chat_id, f"Synthesis（{synthesis_ai}）\n{synthesis_text}")

        telegram_command_state["history"] = history
        telegram_command_state["browser_ready"] = browser_ready
        summary = _build_conversation_summary(topic, history)
        if interrupted:
            await _send_telegram_to_chat(chat_id, "已收到 /stop，追问任务停止。以下是当前摘要：")
        await _send_telegram_to_chat(chat_id, summary)
        telegram_stop_requested = False


async def _handle_telegram_text(chat_id: str, text: str) -> None:
    global telegram_stop_requested

    command, args = _parse_telegram_command(text)
    if not command:
        command = "/followup" if str(telegram_command_state.get("topic", "")).strip() else "/ask"
        args = text.strip()

    if command in {"/start", "/help"}:
        await _send_telegram_to_chat(chat_id, _telegram_help_text())
        return

    if command == "/stop":
        telegram_stop_requested = True
        await _send_telegram_to_chat(chat_id, "已收到停止请求，会在当前步骤完成后停止。")
        return

    if command == "/reset":
        if telegram_command_lock.locked():
            await _send_telegram_to_chat(chat_id, "当前任务执行中，暂时无法 reset。")
            return
        telegram_command_state["topic"] = ""
        telegram_command_state["history"] = []
        telegram_command_state["ai_order"] = list(ALL_AIS)
        telegram_command_state["interaction_mode"] = True
        await _send_telegram_to_chat(chat_id, "远程会话已清空。")
        return

    if command == "/status":
        if telegram_command_lock.locked():
            await _send_telegram_to_chat(chat_id, "当前有任务执行中，状态可能变化中。")
        status_text = await _build_telegram_status_text()
        await _send_telegram_to_chat(chat_id, status_text)
        return

    if telegram_command_lock.locked():
        await _send_telegram_to_chat(chat_id, "已有任务在执行。可先发 /stop，或稍后再发命令。")
        return

    if command in {"/ask", "/run"}:
        if not args:
            await _send_telegram_to_chat(chat_id, "用法: /ask [r=轮数] 话题")
            return
        rounds = 2
        topic_text = args
        rounds_match = re.match(r"^(?:r|rounds)\s*=\s*(\d+)\s+(.+)$", args, flags=re.IGNORECASE | re.DOTALL)
        if rounds_match:
            rounds = int(rounds_match.group(1))
            topic_text = rounds_match.group(2).strip()
        async with telegram_command_lock:
            await _run_telegram_topic(chat_id, topic_text, rounds=rounds, interaction_mode=True)
        return

    if command in {"/followup", "/f"}:
        if not args:
            await _send_telegram_to_chat(chat_id, "用法: /followup 追问内容")
            return
        async with telegram_command_lock:
            await _run_telegram_followup(chat_id, args)
        return

    await _send_telegram_to_chat(chat_id, f"未知命令: {command}\n发送 /help 查看可用命令。")


def _extract_telegram_text_message(update: dict[str, Any]) -> tuple[str, str]:
    message = update.get("message")
    if not isinstance(message, dict):
        return "", ""
    text = str(message.get("text") or "").strip()
    chat = message.get("chat")
    if not isinstance(chat, dict):
        return "", ""
    chat_id = str(chat.get("id") or "").strip()
    if not chat_id or not text:
        return "", ""
    return chat_id, text


async def _process_telegram_update(update: dict[str, Any]) -> None:
    chat_id, text = _extract_telegram_text_message(update)
    if not chat_id or not text:
        return

    allowed_chat_id = str(telegram_config.get("chat_id", "")).strip()
    if allowed_chat_id and chat_id != allowed_chat_id:
        logger.info("Ignored Telegram command from unauthorized chat id: %s", chat_id)
        return
    if not allowed_chat_id:
        telegram_config["chat_id"] = chat_id
        _save_telegram_config(telegram_config)
        logger.info("Auto-bound Telegram chat id to %s", chat_id)

    await _handle_telegram_text(chat_id, text)


async def _telegram_poll_loop() -> None:
    global telegram_update_offset, telegram_backlog_skipped

    logger.info("Telegram control loop started.")
    while not telegram_poll_stop.is_set():
        enabled = bool(telegram_config.get("enabled", False))
        token = str(telegram_config.get("bot_token", "")).strip()
        if not enabled or not token:
            await asyncio.sleep(TELEGRAM_POLL_INTERVAL_SECONDS)
            continue

        if not telegram_backlog_skipped:
            ok, updates, detail = await _telegram_get_updates(token, 0, 0, limit=1)
            if ok and updates:
                try:
                    telegram_update_offset = int(updates[-1].get("update_id", 0)) + 1
                except Exception:
                    telegram_update_offset = 0
            elif not ok and detail:
                logger.warning("Telegram initial sync failed: %s", detail)
            telegram_backlog_skipped = True

        ok, updates, detail = await _telegram_get_updates(
            token,
            telegram_update_offset,
            TELEGRAM_POLL_TIMEOUT_SECONDS,
            limit=20,
        )
        if not ok:
            logger.warning("Telegram polling error: %s", detail)
            await asyncio.sleep(TELEGRAM_POLL_INTERVAL_SECONDS)
            continue

        if not updates:
            continue

        for update in updates:
            try:
                update_id = int(update.get("update_id", 0))
            except Exception:
                update_id = 0
            if update_id >= telegram_update_offset:
                telegram_update_offset = update_id + 1
            asyncio.create_task(_process_telegram_update(update))

    logger.info("Telegram control loop stopped.")


async def _check_real_ai_state(ai_name: str) -> dict[str, Any]:
    if ai_name == AI_OPENCLAW:
        ready, detail = await _check_openclaw_runtime()
        return {
            "ok": ready,
            "status": "ready" if ready else "cli_unavailable",
            "details": detail,
            "url": "local-cli",
            "session_id": openclaw_session_id,
        }

    page = await _get_or_open_page(ai_name)
    if page is None:
        return {
            "ok": False,
            "status": "unreachable",
            "details": "Could not connect/open page via CDP.",
            "url": "",
        }

    current_url = page.url
    if _is_login_url(current_url):
        return {
            "ok": False,
            "status": "login_required",
            "details": f"{ai_name} page requires login.",
            "url": current_url,
        }

    selectors = CHATGPT_INPUT_SELECTORS if ai_name == AI_CHATGPT else GEMINI_INPUT_SELECTORS
    input_box = await _query_first(page, selectors, wait_ms=2500)
    if input_box is None:
        return {
            "ok": False,
            "status": "input_not_found",
            "details": f"{ai_name} input box not found.",
            "url": current_url,
        }

    return {
        "ok": True,
        "status": "ready",
        "details": f"{ai_name} page and input box are available.",
        "url": current_url,
    }


async def send_message(websocket: WebSocket, message: dict[str, Any]) -> None:
    try:
        await websocket.send_json(message)
    except Exception as exc:
        logger.warning("Failed sending websocket message: %s", exc)


async def broadcast_message(message: dict[str, Any]) -> None:
    stale_connections: list[WebSocket] = []
    for connection in active_connections:
        try:
            await connection.send_json(message)
        except Exception:
            stale_connections.append(connection)
    for stale in stale_connections:
        active_connections.discard(stale)


def _get_or_create_session_state(websocket: WebSocket) -> dict[str, Any]:
    key = _ws_key(websocket)
    state = session_states.get(key)
    if state is None:
        state = {
            "lock": asyncio.Lock(),
            "topic": "",
            "ai_order": [],
            "history": [],
            "browser_ready": False,
            "interaction_mode": True,
            "notify_telegram": False,
        }
        session_states[key] = state
    return state


def _resolve_turn_order(base_order: list[str], mentions: list[str]) -> list[str]:
    if not mentions:
        return list(base_order)
    prioritized = [ai for ai in mentions if ai in base_order]
    tail = [ai for ai in base_order if ai not in prioritized]
    return prioritized + tail


def _build_turn_topic(
    base_topic: str,
    ai_name: str,
    round_index: int,
    total_rounds: int,
    interaction_mode: bool,
    mention_targets: list[str],
    followup_text: str = "",
) -> str:
    main_topic = base_topic.strip()
    lines = [main_topic if main_topic else "General discussion"]
    if followup_text.strip():
        lines.append(f"Follow-up request: {followup_text.strip()}")
    lines.append(f"Current turn: {ai_name} ({round_index}/{total_rounds})")
    if interaction_mode:
        lines.append("Interaction mode is ON. Engage with previous AI points when relevant.")
    if mention_targets:
        lines.append("Mentioned in this turn: " + ", ".join(mention_targets))
        if ai_name in mention_targets:
            lines.append("You are directly mentioned by the user in this turn.")
    return "\n".join(lines)


def _pick_synthesis_ai(ai_order: list[str], browser_ready: bool) -> str:
    for ai_name in (AI_CHATGPT, AI_GEMINI, AI_OPENCLAW):
        if ai_name not in ai_order:
            continue
        if ai_name in REAL_AIS and not browser_ready:
            continue
        return ai_name
    return AI_OPENCLAW


async def _run_ai_turn(
    websocket: WebSocket,
    ai_name: str,
    turn_topic: str,
    history: list[dict[str, str]],
    browser_ready: bool,
    round_index: int,
    step_index: int,
    total_steps: int,
    direct_mention: bool = False,
    mode: str = "normal",
) -> int:
    next_step = step_index + 1
    await send_message(
        websocket,
        {
            "ai": ai_name,
            "status": "thinking",
            "round": round_index,
            "step": next_step,
            "total_steps": total_steps,
            "timestamp": now_iso(),
        },
    )

    reply = await generate_ai_reply(
        ai_name,
        turn_topic,
        history,
        browser_ready,
        mode=mode,
        direct_mention=direct_mention,
    )
    message = {
        "ai": ai_name,
        "content": reply,
        "round": round_index,
        "step": next_step,
        "total_steps": total_steps,
        "timestamp": now_iso(),
    }
    await send_message(websocket, message)
    history.append({"ai": ai_name, "content": reply})
    await asyncio.sleep(0.35)
    return next_step


async def _emit_final_synthesis(
    websocket: WebSocket,
    topic: str,
    ai_order: list[str],
    history: list[dict[str, str]],
    browser_ready: bool,
    followup_text: str = "",
) -> None:
    if len(ai_order) < 2:
        return

    synthesis_ai = _pick_synthesis_ai(ai_order, browser_ready)
    await send_message(
        websocket,
        {
            "ai": "Synthesis",
            "status": "thinking",
            "timestamp": now_iso(),
        },
    )
    synthesis_topic = (
        f"Main topic: {topic}\n"
        f"{'User follow-up: ' + followup_text if followup_text else ''}\n"
        "Please synthesize the multi-model discussion and output:\n"
        "1) Consensus\n2) Key disagreements\n3) Final actionable recommendation."
    )
    synthesis_text = await generate_ai_reply(
        synthesis_ai,
        synthesis_topic,
        history,
        browser_ready,
        mode="synthesis",
    )
    await send_message(
        websocket,
        {
            "ai": "Synthesis",
            "source_ai": synthesis_ai,
            "content": synthesis_text,
            "timestamp": now_iso(),
            "event": "final_synthesis",
        },
    )
    history.append({"ai": "Synthesis", "content": synthesis_text})


async def handle_conversation(websocket: WebSocket, data: dict[str, Any]) -> None:
    global openclaw_session_id

    state = _get_or_create_session_state(websocket)
    state_lock: asyncio.Lock = state["lock"]
    if state_lock.locked():
        await send_message(
            websocket,
            {
                "ai": "System",
                "content": "Another request is in progress. Please wait for it to finish.",
                "timestamp": now_iso(),
            },
        )
        return
    if orchestration_lock.locked():
        await send_message(
            websocket,
            {
                "ai": "System",
                "content": "Another automation task is running. Please retry in a moment.",
                "timestamp": now_iso(),
                "event": "conversation_done",
            },
        )
        return

    raw_topic = str(data.get("topic", "")).strip()
    mention_targets = _extract_mentions(raw_topic)
    topic = _strip_mentions(raw_topic) or raw_topic
    if not topic:
        await send_message(
            websocket,
            {
                "ai": "System",
                "content": "Topic is required.",
                "timestamp": now_iso(),
                "event": "conversation_done",
            },
        )
        return

    requested_rounds = data.get("rounds", 3)
    try:
        rounds = int(requested_rounds)
    except (TypeError, ValueError):
        rounds = 3
    rounds = max(1, min(10, rounds))

    ai_order = _build_ai_order_from_flags(data)
    notify_telegram = bool(data.get("notify_telegram", False))
    interaction_mode = bool(data.get("interaction_mode", True))

    if not ai_order:
        await send_message(
            websocket,
            {
                "ai": "System",
                "content": "Select at least one AI.",
                "timestamp": now_iso(),
                "event": "conversation_done",
            },
        )
        return

    ai_order = _resolve_turn_order(ai_order, mention_targets)

    async with state_lock:
        async with orchestration_lock:
            if AI_OPENCLAW in ai_order:
                openclaw_session_id = f"multi-ai-chat-{_ws_key(websocket)}-{int(datetime.now().timestamp())}"

            browser_ready = await ensure_browser_ready()
            if not browser_ready and any(ai in REAL_AIS for ai in ai_order):
                details = browser_last_error or "No CDP endpoint found."
                await send_message(
                    websocket,
                    {
                        "ai": "System",
                        "content": (
                            "Real-browser mode is OFF. ChatGPT/Gemini will return setup guidance instead of live replies. "
                            f"CDP URL: {CHROME_CDP_URL}. Error: {details}"
                        ),
                        "timestamp": now_iso(),
                    },
                )

            await send_message(
                websocket,
                {
                    "ai": "System",
                    "content": f'Starting discussion on "{topic}" ({rounds} rounds).',
                    "timestamp": now_iso(),
                },
            )

            history: list[dict[str, str]] = []
            total_steps = rounds * len(ai_order)
            step_index = 0

            for round_idx in range(1, rounds + 1):
                round_mentions = mention_targets if round_idx == 1 else []
                for ai_name in ai_order:
                    turn_topic = _build_turn_topic(
                        topic,
                        ai_name,
                        round_idx,
                        rounds,
                        interaction_mode,
                        round_mentions,
                    )
                    step_index = await _run_ai_turn(
                        websocket,
                        ai_name,
                        turn_topic,
                        history,
                        browser_ready,
                        round_idx,
                        step_index,
                        total_steps,
                        direct_mention=ai_name in round_mentions,
                    )

            if interaction_mode:
                await _emit_final_synthesis(websocket, topic, ai_order, history, browser_ready)

            state["topic"] = topic
            state["ai_order"] = ai_order
            state["history"] = history
            state["browser_ready"] = browser_ready
            state["interaction_mode"] = interaction_mode
            state["notify_telegram"] = notify_telegram
            state["openclaw_session_id"] = openclaw_session_id

            if notify_telegram:
                summary = _build_conversation_summary(topic, history)
                sent, detail = await _send_telegram_chunks(summary)
                await send_message(
                    websocket,
                    {
                        "ai": "System",
                        "content": ("Telegram summary sent." if sent else f"Telegram summary failed: {detail}"),
                        "timestamp": now_iso(),
                    },
                )

            await send_message(
                websocket,
                {
                    "ai": "System",
                    "content": "Conversation finished.",
                    "timestamp": now_iso(),
                    "event": "conversation_done",
                },
            )


async def handle_followup(websocket: WebSocket, data: dict[str, Any]) -> None:
    global openclaw_session_id

    state = _get_or_create_session_state(websocket)
    state_lock: asyncio.Lock = state["lock"]
    if state_lock.locked():
        await send_message(
            websocket,
            {
                "ai": "System",
                "content": "Another request is in progress. Please wait for it to finish.",
                "timestamp": now_iso(),
            },
        )
        return
    if orchestration_lock.locked():
        await send_message(
            websocket,
            {
                "ai": "System",
                "content": "Another automation task is running. Please retry in a moment.",
                "timestamp": now_iso(),
                "event": "followup_done",
            },
        )
        return

    content_raw = str(data.get("content", "")).strip()
    if not content_raw:
        await send_message(
            websocket,
            {
                "ai": "System",
                "content": "Follow-up content is required.",
                "timestamp": now_iso(),
            },
        )
        return

    async with state_lock:
        async with orchestration_lock:
            if state.get("openclaw_session_id"):
                openclaw_session_id = str(state["openclaw_session_id"])

            topic = str(state.get("topic", "")).strip()
            if not topic:
                await send_message(
                    websocket,
                    {
                        "ai": "System",
                        "content": "Start a main topic discussion first, then send follow-up questions.",
                        "timestamp": now_iso(),
                        "event": "followup_done",
                    },
                )
                return

            base_order = list(state.get("ai_order") or ALL_AIS)
            if _has_explicit_ai_flags(data):
                default_flags = {ai_name: ai_name in base_order for ai_name in ALL_AIS}
                selected_order = _build_ai_order_from_flags(data, default_flags=default_flags)
                base_order = [ai_name for ai_name in ALL_AIS if ai_name in selected_order]
                if not base_order:
                    await send_message(
                        websocket,
                        {
                            "ai": "System",
                            "content": "Select at least one AI for follow-up.",
                            "timestamp": now_iso(),
                            "event": "followup_done",
                        },
                    )
                    return
                state["ai_order"] = list(base_order)

            interaction_mode = bool(state.get("interaction_mode", True))
            browser_ready = await ensure_browser_ready()
            state["browser_ready"] = browser_ready

            mention_targets = _extract_mentions(content_raw, base_order)
            followup_text = _strip_mentions(content_raw) or content_raw
            target_order = mention_targets if mention_targets else list(base_order)

            history: list[dict[str, str]] = list(state.get("history") or [])
            await send_message(
                websocket,
                {
                    "ai": "User",
                    "content": content_raw,
                    "timestamp": now_iso(),
                },
            )
            history.append({"ai": "User", "content": content_raw})

            await send_message(
                websocket,
                {
                    "ai": "System",
                    "content": "Follow-up discussion started.",
                    "timestamp": now_iso(),
                },
            )

            total_steps = len(target_order)
            step_index = 0
            for ai_name in target_order:
                turn_topic = _build_turn_topic(
                    topic,
                    ai_name,
                    1,
                    1,
                    interaction_mode,
                    mention_targets,
                    followup_text=followup_text,
                )
                step_index = await _run_ai_turn(
                    websocket,
                    ai_name,
                    turn_topic,
                    history,
                    browser_ready,
                    1,
                    step_index,
                    total_steps,
                    direct_mention=ai_name in mention_targets,
                )

            if interaction_mode:
                await _emit_final_synthesis(
                    websocket,
                    topic,
                    target_order,
                    history,
                    browser_ready,
                    followup_text=followup_text,
                )

            state["history"] = history
            state["openclaw_session_id"] = openclaw_session_id
            if bool(state.get("notify_telegram", False)):
                summary = _build_conversation_summary(topic, history)
                sent, detail = await _send_telegram_chunks(summary)
                await send_message(
                    websocket,
                    {
                        "ai": "System",
                        "content": ("Telegram summary sent." if sent else f"Telegram summary failed: {detail}"),
                        "timestamp": now_iso(),
                    },
                )
            await send_message(
                websocket,
                {
                    "ai": "System",
                    "content": "Follow-up finished.",
                    "timestamp": now_iso(),
                    "event": "followup_done",
                },
            )


@app.on_event("startup")
async def app_startup() -> None:
    global telegram_poll_task, telegram_update_offset, telegram_backlog_skipped
    telegram_poll_stop.clear()
    telegram_update_offset = 0
    telegram_backlog_skipped = False
    if telegram_poll_task is None or telegram_poll_task.done():
        telegram_poll_task = asyncio.create_task(_telegram_poll_loop())


@app.on_event("shutdown")
async def app_shutdown() -> None:
    global telegram_poll_task
    telegram_poll_stop.set()
    task = telegram_poll_task
    telegram_poll_task = None
    if task is None:
        return
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket) -> None:
    await websocket.accept()
    active_connections.add(websocket)
    logger.info("WebSocket connected. Active=%s", len(active_connections))

    browser_ready = await ensure_browser_ready()
    await send_message(
        websocket,
        {
            "ai": "System",
            "content": (
                "Real-browser mode connected."
                if browser_ready
                else "Demo mode: browser not connected. Start Chrome debug session for real AI."
            ),
            "mode": "real" if browser_ready else "demo",
            "timestamp": now_iso(),
        },
    )

    try:
        while True:
            raw = await websocket.receive_text()
            try:
                message = json.loads(raw)
            except json.JSONDecodeError:
                await send_message(
                    websocket,
                    {
                        "ai": "System",
                        "content": "Invalid JSON payload.",
                        "timestamp": now_iso(),
                    },
                )
                continue

            msg_type = message.get("type")
            if msg_type == "start_conversation":
                await handle_conversation(websocket, message.get("data", {}))
            elif msg_type == "followup":
                await handle_followup(websocket, message.get("data", {}))
            elif msg_type == "manual_message":
                await broadcast_message(
                    {
                        "ai": "User",
                        "content": str(message.get("content", "")).strip(),
                        "timestamp": now_iso(),
                    }
                )
            elif msg_type == "stop":
                await send_message(
                    websocket,
                    {
                        "ai": "System",
                        "content": "Stopped by user.",
                        "timestamp": now_iso(),
                        "event": "conversation_done",
                    },
                )
                break
            else:
                await send_message(
                    websocket,
                    {
                        "ai": "System",
                        "content": f"Unknown message type: {msg_type}",
                        "timestamp": now_iso(),
                    },
                )
    except WebSocketDisconnect:
        logger.info("WebSocket disconnected.")
    except Exception as exc:
        logger.exception("WebSocket error: %s", exc)
    finally:
        active_connections.discard(websocket)
        session_states.pop(_ws_key(websocket), None)
        logger.info("WebSocket cleanup complete. Active=%s", len(active_connections))


@app.get("/", response_class=HTMLResponse)
async def get_frontend():
    base = os.path.dirname(__file__)
    real_index = os.path.join(base, "index_real.html")
    if os.path.exists(real_index):
        return FileResponse(real_index)

    fallback = os.path.join(base, "index.html")
    if os.path.exists(fallback):
        return FileResponse(fallback)

    return HTMLResponse("<h1>Frontend file not found</h1>", status_code=404)


@app.get("/health")
async def health_check() -> dict[str, Any]:
    openclaw_ready, _ = await _check_openclaw_runtime()
    return {
        "status": "ok",
        "service": "multi-ai-chat-real",
        "playwright_available": PLAYWRIGHT_AVAILABLE,
        "browser_connected": _is_browser_connected(),
        "openclaw_ready": openclaw_ready,
        "openclaw_session_id": openclaw_session_id,
        "openclaw_last_error": openclaw_last_error,
        "cdp_url": CHROME_CDP_URL,
        "browser_last_error": browser_last_error,
        "active_connections": len(active_connections),
        "timestamp": now_iso(),
    }


@app.get("/api/self-check")
async def self_check() -> dict[str, Any]:
    browser_ready = await ensure_browser_ready()

    agents: dict[str, Any] = {AI_OPENCLAW: await _check_real_ai_state(AI_OPENCLAW)}

    if browser_ready:
        await _refresh_known_pages()
        agents[AI_CHATGPT] = await _check_real_ai_state(AI_CHATGPT)
        agents[AI_GEMINI] = await _check_real_ai_state(AI_GEMINI)
    else:
        reason = browser_last_error or "No CDP endpoint found."
        agents[AI_CHATGPT] = {
            "ok": False,
            "status": "browser_not_connected",
            "details": reason,
            "url": "",
        }
        agents[AI_GEMINI] = {
            "ok": False,
            "status": "browser_not_connected",
            "details": reason,
            "url": "",
        }

    return {
        "ok": browser_ready,
        "mode": "real" if browser_ready else "demo",
        "cdp_url": CHROME_CDP_URL,
        "browser_last_error": browser_last_error,
        "openclaw_last_error": openclaw_last_error,
        "agents": agents,
        "timestamp": now_iso(),
    }


@app.get("/api/config/telegram")
async def get_telegram_config() -> dict[str, Any]:
    return {
        "enabled": bool(telegram_config.get("enabled", False)),
        "chat_id": str(telegram_config.get("chat_id", "")),
        "bot_token_masked": _mask_secret(str(telegram_config.get("bot_token", ""))),
    }


@app.post("/api/config/telegram")
async def set_telegram_config(payload: TelegramConfigUpdate) -> dict[str, Any]:
    global telegram_update_offset, telegram_backlog_skipped
    existing_token = str(telegram_config.get("bot_token", "")).strip()
    existing_chat_id = str(telegram_config.get("chat_id", "")).strip()
    existing_enabled = bool(telegram_config.get("enabled", False))

    telegram_config["enabled"] = payload.enabled
    telegram_config["bot_token"] = payload.bot_token.strip() or existing_token
    telegram_config["chat_id"] = payload.chat_id.strip() or existing_chat_id
    if (
        str(telegram_config.get("bot_token", "")).strip() != existing_token
        or bool(telegram_config.get("enabled", False)) != existing_enabled
    ):
        telegram_update_offset = 0
        telegram_backlog_skipped = False
    _save_telegram_config(telegram_config)
    return {
        "success": True,
        "enabled": bool(telegram_config["enabled"]),
        "chat_id": telegram_config["chat_id"],
        "bot_token_masked": _mask_secret(telegram_config["bot_token"]),
    }


@app.post("/api/telegram/test")
async def send_telegram_test(payload: TelegramTestRequest) -> dict[str, Any]:
    effective = {
        "enabled": payload.enabled if payload.enabled is not None else bool(telegram_config.get("enabled", False)),
        "bot_token": payload.bot_token.strip(),
        "chat_id": payload.chat_id.strip(),
    }
    sent, detail = await _send_telegram_chunks(
        payload.text.strip() or "Multi-AI Chat Telegram test message.",
        config_override=effective,
        ignore_enabled=True,
    )
    return {"success": sent, "message": detail}


@app.post("/api/chat")
async def chat_endpoint(_: ConversationRequest) -> dict[str, Any]:
    return {"success": True, "message": "Use /ws for real-time chat."}


if __name__ == "__main__":
    import uvicorn

    print("=" * 58)
    print("Multi-AI Chat Server")
    print("=" * 58)
    print(f"Frontend:   http://localhost:{APP_PORT}")
    print(f"WebSocket:  ws://localhost:{APP_PORT}/ws")
    print(f"Health:     http://localhost:{APP_PORT}/health")
    print(f"Self-check: http://localhost:{APP_PORT}/api/self-check")
    print(f"CDP target: {CHROME_CDP_URL}")
    print("=" * 58)
    uvicorn.run(app, host="0.0.0.0", port=APP_PORT)


