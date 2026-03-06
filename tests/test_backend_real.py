import unittest
from unittest.mock import AsyncMock, patch

import backend_real


class FakeWebSocket:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    async def send_json(self, message: dict) -> None:
        self.sent.append(message)


class BackendLogicTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        backend_real.session_states.clear()
        backend_real.openclaw_session_id = None

    def test_build_prompt_does_not_prefix_topic_twice(self) -> None:
        prompt = backend_real._build_prompt("Main topic: General discussion", [], backend_real.AI_CHATGPT)
        first_line = prompt.splitlines()[0]
        self.assertEqual(first_line, "Main topic: General discussion")
        self.assertFalse(first_line.startswith("Topic: "))

    def test_build_ai_order_from_flags(self) -> None:
        order = backend_real._build_ai_order_from_flags(
            {"use_chatgpt": False, "use_gemini": True, "use_openclaw": False}
        )
        self.assertEqual(order, [backend_real.AI_GEMINI])

    def test_extract_openclaw_reply_supports_stdout_or_stderr(self) -> None:
        stdout_payload = (
            '{"payloads":[{"text":"hello"}],"meta":{"agentMeta":{"sessionId":"sid-1"}}}'
        )
        reply, session_id = backend_real._extract_openclaw_reply(stdout_payload, "")
        self.assertEqual(reply, "hello")
        self.assertEqual(session_id, "sid-1")

        stderr_payload = (
            '{"payloads":[{"text":"from-stderr"}],"meta":{"agentMeta":{"sessionId":"sid-2"}}}'
        )
        reply2, session_id2 = backend_real._extract_openclaw_reply("noise", stderr_payload)
        self.assertEqual(reply2, "from-stderr")
        self.assertEqual(session_id2, "sid-2")

    def test_gemini_pending_text_detection(self) -> None:
        self.assertTrue(backend_real._is_gemini_pending_text("Reviewing The LUNR Inquiry"))
        self.assertTrue(backend_real._is_gemini_pending_text("Answer now"))
        self.assertFalse(backend_real._is_gemini_pending_text("LUNR 近期波动主要受合同预期和成交量影响。"))

    async def test_followup_requires_existing_main_topic(self) -> None:
        ws = FakeWebSocket()
        await backend_real.handle_followup(ws, {"content": "continue"})

        self.assertTrue(ws.sent)
        system_messages = [msg for msg in ws.sent if msg.get("ai") == "System"]
        self.assertTrue(
            any("Start a main topic discussion first" in msg.get("content", "") for msg in system_messages)
        )
        self.assertFalse(any("General discussion" in msg.get("content", "") for msg in ws.sent))

    async def test_followup_respects_selected_ai_flags(self) -> None:
        ws = FakeWebSocket()
        state = backend_real._get_or_create_session_state(ws)
        state["topic"] = "Test topic"
        state["ai_order"] = [backend_real.AI_CHATGPT, backend_real.AI_GEMINI, backend_real.AI_OPENCLAW]
        state["history"] = []
        state["interaction_mode"] = False

        turn_order: list[str] = []

        async def fake_run_ai_turn(
            websocket,
            ai_name,
            turn_topic,
            history,
            browser_ready,
            round_index,
            step_index,
            total_steps,
            direct_mention=False,
            mode="normal",
        ):
            del websocket, turn_topic, history, browser_ready, round_index, total_steps, direct_mention, mode
            turn_order.append(ai_name)
            return step_index + 1

        with (
            patch("backend_real.ensure_browser_ready", new=AsyncMock(return_value=False)),
            patch("backend_real._run_ai_turn", new=fake_run_ai_turn),
            patch("backend_real._emit_final_synthesis", new=AsyncMock()),
        ):
            await backend_real.handle_followup(
                ws,
                {
                    "content": "follow-up question",
                    "use_chatgpt": False,
                    "use_gemini": True,
                    "use_openclaw": False,
                },
            )

        self.assertEqual(turn_order, [backend_real.AI_GEMINI])
        self.assertEqual(state["ai_order"], [backend_real.AI_GEMINI])


if __name__ == "__main__":
    unittest.main()
