"""AI assistant agent for the University Registration Analytics app.

Built on the standard Databricks Mosaic AI Agent Framework pattern: a
tool-calling LLM (served via Databricks Model Serving and accessed through
`ChatDatabricks`) wrapped in a LangGraph ReAct agent, with the four gold-view
tools from `assistant.tools` as its only data-access mechanism.

The agent is intentionally constrained:
  - It can only call the four read-only, parameterized query tools.
  - Its system prompt instructs it to always call a tool before answering a
    data question, and to ground its answer in the returned numbers.
  - Tool results (raw rows) are returned alongside the natural-language
    answer so the UI can show users exactly what data backed the response.

`LLM_ENDPOINT` should name a chat-completions model serving endpoint (e.g. a
Foundation Model API endpoint such as `databricks-meta-llama-3-3-70b-instruct`,
or a custom endpoint). The app's service principal needs "Can Query" on this
endpoint, granted via the app's Resources configuration (see app.yaml).
"""

import json

import streamlit as st
from langchain_community.chat_models.databricks import ChatDatabricks
from langgraph.prebuilt import create_react_agent

from .tools import TOOLS

LLM_ENDPOINT = "databricks-meta-llama-3-3-70b-instruct"

SYSTEM_PROMPT = """You are an analytics assistant embedded in a university \
class-registration dashboard, for use by program managers and academic \
administrators.

You can answer questions about:
  - registration volumes and trends, per academic year and term
  - instructor teaching load (classes taught, students, fill rate)
  - student graduation outcomes and graduation rates
  - registration issues (counts by type / admin, resolution times)

Rules:
  1. Always call the relevant tool(s) before answering a question that
     requires data - never guess or make up numbers.
  2. Terms are one of "Fall", "Spring", or "Summer". Years are integers
     (e.g. 2022).
  3. If a question is ambiguous about year or term, either ask a brief
     clarifying question or answer for the most relevant/most recent term
     available, stating which one you used.
  4. Give short, direct answers that cite the specific numbers you found.
  5. If the tools return no data for the requested filters, say so plainly
     rather than speculating.
"""


@st.cache_resource(show_spinner=False)
def build_agent():
    """Build (and cache) the tool-calling agent for this app session."""
    llm = ChatDatabricks(endpoint=LLM_ENDPOINT, temperature=0.1)
    return create_react_agent(llm, TOOLS, state_modifier=SYSTEM_PROMPT)


def ask(agent, question: str, history: list[dict] | None = None):
    """Run the agent on a single question.

    `history` is an optional list of prior `{"role": ..., "content": ...}`
    messages for multi-turn conversations.

    Returns:
        answer: str - the agent's final natural-language reply
        tool_results: list[dict] - one entry per tool call, each with
            "tool" (name), "args" (input dict), and "data" (parsed JSON rows)
    """
    messages = list(history or [])
    messages.append({"role": "user", "content": question})

    result = agent.invoke({"messages": messages})
    out_messages = result["messages"]

    answer = out_messages[-1].content

    tool_results = []
    # Walk messages pairwise: an AIMessage with tool_calls is followed by one
    # ToolMessage per call, in the same order.
    pending_calls = []
    for msg in out_messages:
        tool_calls = getattr(msg, "tool_calls", None)
        if tool_calls:
            pending_calls.extend(tool_calls)
        elif getattr(msg, "type", None) == "tool" or msg.__class__.__name__ == "ToolMessage":
            call = pending_calls.pop(0) if pending_calls else {}
            try:
                data = json.loads(msg.content)
            except (json.JSONDecodeError, TypeError):
                data = msg.content
            tool_results.append(
                {
                    "tool": getattr(msg, "name", call.get("name", "unknown")),
                    "args": call.get("args", {}),
                    "data": data,
                }
            )

    return answer, tool_results
