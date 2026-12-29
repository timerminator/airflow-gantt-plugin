"""Render the self-contained interactive HTML viewer for a profile payload."""

from __future__ import annotations

import html
import json
from pathlib import Path

PACKAGE_DIR = Path(__file__).resolve().parent
TEMPLATE_PATH = PACKAGE_DIR / "template.html"
VENDOR_VIS_PATH = PACKAGE_DIR / "vendor" / "vis-network.min.js"
VIS_CDN_URL = "https://unpkg.com/vis-network@9.1.9/standalone/umd/vis-network.min.js"

_PAYLOAD_TOKEN = "/*__PAYLOAD__*/"
_VIS_TOKEN = "<!--__VIS_NETWORK__-->"
_TITLE_TOKEN = "__TITLE__"


def render_html(
    payload: dict,
    *,
    title: str | None = None,
    inline_vis: bool = True,
) -> str:
    """Return a complete HTML document showing *payload* as an interactive graph.

    The vendored vis-network bundle is inlined so the file works offline and is
    fully self-contained.  If the vendor file is missing, a CDN ``<script>`` tag
    is used instead.
    """
    template = TEMPLATE_PATH.read_text(encoding="utf-8")

    payload_json = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace(
        "</", "<\\/"
    )
    vis_block = _vis_script(inline_vis)
    if title is None:
        title = _default_title(payload)
    safe_title = html.escape(title, quote=True)

    result = template.replace(_TITLE_TOKEN, safe_title)
    result = result.replace(_VIS_TOKEN, vis_block)
    # Payload goes last so arbitrary data in it can never be mistaken for tokens.
    result = result.replace(_PAYLOAD_TOKEN, payload_json)
    return result


def _vis_script(inline_vis: bool) -> str:
    if inline_vis and VENDOR_VIS_PATH.exists():
        code = VENDOR_VIS_PATH.read_text(encoding="utf-8")
        # Never let a bundled "`</script>`" terminate the tag early.
        code = code.replace("</script", "<\\/script")
        return f"<script>\n{code}\n</script>"
    return f'<script src="{VIS_CDN_URL}"></script>'


def _default_title(payload: dict) -> str:
    source = payload.get("source") or ""
    return f"Impala query profile graph — {source}" if source else "Impala query profile graph"
