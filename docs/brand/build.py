"""Build the README's "How it works" diagram from the repository itself.

    python docs/brand/build.py        # writes docs/img/how-it-works-{light,dark}.svg

No dependency beyond what CI installs (PyYAML, through ``tools/validate_repo.py``).
Every number drawn here is read from the files CI checks, so the picture cannot
disagree with the contracts:

- the 16 stages and their order: ``tools/validate_repo.py`` (``EXPECTED_TASKS``),
  cross-checked against ``workflows/full_job.json``;
- the taxonomy count and the forbidden gold columns: ``tools/validate_repo.py``;
- the contract-test count: the ``test_*`` methods in ``tests/test_repository_contracts.py``.

The diagram shows the design as contracted. It is not evidence of a Databricks run:
none is recorded (``docs/16_validation_record.md``), and the footer says so.
"""

from __future__ import annotations

import ast
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
IMG = ROOT / "docs" / "img"
sys.path.insert(0, str(ROOT))

from tools.validate_repo import (  # noqa: E402
    EXPECTED_TASKS,
    FORBIDDEN_GOLD_COLUMNS,
    TAXONOMY_FIELDS,
)

ACCENT = "#9a4b6e"

THEMES = {
    "light": {
        "bg": "#f7f5f0", "card": "#ffffff", "ink": "#1e2a32", "muted": "#5b6670",
        "line": "#d9d4c7", "accent": ACCENT, "accent_soft": "#f1e3ea",
        "kept": "#1f5f8b", "kept_soft": "#dde8f1",
    },
    "dark": {
        "bg": "#0d1117", "card": "#161b22", "ink": "#e6edf3", "muted": "#9aa7b4",
        "line": "#30363d", "accent": "#d17fa3", "accent_soft": "#3a1d2b",
        "kept": "#6ea8d8", "kept_soft": "#16293a",
    },
}

SANS = "Segoe UI, -apple-system, BlinkMacSystemFont, Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Consolas, Menlo, monospace"


# --------------------------------------------------------------------------- facts


def facts() -> dict[str, int]:
    job = json.loads((ROOT / "workflows" / "full_job.json").read_text(encoding="utf-8"))
    job_tasks = [task["task_key"] for task in job["tasks"]]
    if job_tasks != EXPECTED_TASKS:
        raise SystemExit("workflows/full_job.json no longer matches the 16-stage contract")

    tree = ast.parse((ROOT / "tests" / "test_repository_contracts.py").read_text(encoding="utf-8"))
    tests = [
        node.name
        for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name.startswith("test_")
    ]
    return {
        "stages": len(EXPECTED_TASKS),
        "foundation": sum(key.startswith("foundation_") for key in EXPECTED_TASKS),
        "insights": sum(key.startswith("insights_") for key in EXPECTED_TASKS),
        "taxonomies": len(TAXONOMY_FIELDS),
        "forbidden": len(FORBIDDEN_GOLD_COLUMNS),
        "tests": len(tests),
    }


# The 16 stages, grouped into six phases. Each phase lists the stage numbers it
# covers; ``check_phases`` makes sure every contracted stage is drawn exactly once.
FOUNDATION_PHASES = [
    ("01 · 02", "Land the audio", ["WAV files from a UC Volume", "manifest: bronze_audio_files", "optional: mono / 16 kHz"]),
    ("03 · 04 · 05", "Speech to text", ["diarize: who spoke when", "transcribe: what was said", "align both into turns"]),
    ("06 · 07 · 08", "Redact, then translate", ["Presidio + regex + residual scan", "translate redacted text only", "publish analytics-safe turns"]),
]
INSIGHTS_PHASES = [
    ("01 · 02", "Measure and label set", ["talk time, silence, overlap", "{taxonomies} taxonomies to dim tables", "no LLM involved"]),
    ("03 · 04 · 05", "Chunk, embed, index", ["split long calls into chunks", "embed the chunks", "vector index for RAG"]),
    ("06 · 07 · 08", "Insights, then gates", ["LLM labels from the taxonomies", "one consolidated row per call", "gates check labels and schema"]),
]


def check_phases() -> None:
    for prefix, phases, count in (("foundation", FOUNDATION_PHASES, 8), ("insights", INSIGHTS_PHASES, 8)):
        drawn = [int(n) for numbers, _, _ in phases for n in numbers.split(" · ")]
        expected = [int(key.split("_")[1]) for key in EXPECTED_TASKS if key.startswith(prefix)]
        if drawn != expected or len(expected) != count:
            raise SystemExit(f"{prefix} phases do not cover stages {expected}")


# --------------------------------------------------------------------------- drawing


def esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def arrow(p, t, x1, y1, x2, y2, colour=None):
    c = colour or t["muted"]
    p.append(f'<path d="M{x1},{y1} L{x2},{y2}" stroke="{c}" stroke-width="1.8" fill="none"/>')
    if y1 == y2:
        s = 1 if x2 > x1 else -1
        p.append(f'<path d="M{x2},{y2} l{-8 * s},-5 l0,10 z" fill="{c}"/>')
    else:
        s = 1 if y2 > y1 else -1
        p.append(f'<path d="M{x2},{y2} l-5,{-8 * s} l10,0 z" fill="{c}"/>')


def phase_card(p, t, x, y, w, h, numbers, title, lines, *, highlight=False):
    fill = t["accent_soft"] if highlight else t["card"]
    stroke = t["accent"] if highlight else t["line"]
    title_col = t["accent"] if highlight else t["ink"]
    p.append(
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{fill}" '
        f'stroke="{stroke}" stroke-width="1.5"/>'
    )
    p.append(
        f'<text x="{x + 18}" y="{y + 26}" font-family="{MONO}" font-size="12.5" '
        f'fill="{t["muted"]}">stages {esc(numbers)}</text>'
    )
    p.append(
        f'<text x="{x + 18}" y="{y + 52}" font-family="{SANS}" font-size="16" font-weight="600" '
        f'fill="{title_col}">{esc(title)}</text>'
    )
    for k, line in enumerate(lines):
        p.append(
            f'<text x="{x + 18}" y="{y + 78 + k * 19}" font-family="{SANS}" font-size="13" '
            f'fill="{t["muted"]}">{esc(line)}</text>'
        )


def product_card(p, t, x, y, w, h, title, tables, note):
    p.append(
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="12" fill="{t["kept_soft"]}" '
        f'stroke="{t["kept"]}" stroke-width="1.5"/>'
    )
    p.append(
        f'<text x="{x + 18}" y="{y + 26}" font-family="{SANS}" font-size="12.5" '
        f'fill="{t["muted"]}">gold data products</text>'
    )
    p.append(
        f'<text x="{x + 18}" y="{y + 52}" font-family="{SANS}" font-size="16" font-weight="600" '
        f'fill="{t["kept"]}">{esc(title)}</text>'
    )
    for k, line in enumerate(tables):
        p.append(
            f'<text x="{x + 18}" y="{y + 80 + k * 21}" font-family="{MONO}" font-size="12.5" '
            f'fill="{t["ink"]}">{esc(line)}</text>'
        )
    p.append(
        f'<text x="{x + 18}" y="{y + 80 + len(tables) * 21}" font-family="{SANS}" font-size="13" '
        f'fill="{t["muted"]}">{esc(note)}</text>'
    )


def diagram_svg(theme: str) -> str:
    t = THEMES[theme]
    f = facts()
    w, h = 1200, 640
    p = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
        f'aria-label="The {f["stages"]} contracted stages in six phases: Foundation turns WAV audio into redacted '
        'turns, and Insights turns those into call-level metrics and taxonomy-constrained insights. Only redacted '
        'text crosses into Insights.">',
        f'<rect width="{w}" height="{h}" rx="16" fill="{t["bg"]}"/>',
    ]

    margin, gap, cw, ch = 28, 34, 262, 140
    xs = [margin + i * (cw + gap) for i in range(3)]
    px = xs[2] + cw + gap
    pw = w - margin - px

    def lane(y, name, sub):
        p.append(
            f'<text x="{margin}" y="{y}" font-family="{SANS}" font-size="13" font-weight="700" '
            f'letter-spacing="1.2" fill="{t["accent"]}">{esc(name)}</text>'
            f'<text x="{margin + 9 * len(name) + 22}" y="{y}" font-family="{SANS}" font-size="13" '
            f'fill="{t["muted"]}">{esc(sub)}</text>'
        )

    # Foundation row
    y1 = 66
    lane(42, "FOUNDATION", f"{f['foundation']} stages · audio in, redacted turns out")
    for i, (numbers, title, lines) in enumerate(FOUNDATION_PHASES):
        phase_card(p, t, xs[i], y1, cw, ch, numbers, title, lines, highlight=(i == 2))
    for i in range(2):
        arrow(p, t, xs[i] + cw, y1 + ch / 2, xs[i + 1] - 4, y1 + ch / 2)
    product_card(p, t, px, y1, pw, ch, "Redacted turns",
                 ["gold_turns_redacted", "gold_turns_translated"], "the translated table is optional")
    arrow(p, t, xs[2] + cw, y1 + ch / 2, px - 4, y1 + ch / 2)

    # the PII boundary, under the highlighted card
    by = y1 + ch + 26
    p.append(
        f'<text x="{xs[2] + cw / 2}" y="{by}" text-anchor="middle" font-family="{SANS}" font-size="13" '
        f'font-weight="600" fill="{t["accent"]}">PII boundary: downstream reads redacted text</text>'
    )

    # connector: Foundation's product feeds the Insights row
    y2 = 330
    cy = 268
    sx = px + pw / 2
    ex = xs[0] + cw / 2
    p.append(
        f'<path d="M{sx},{y1 + ch} L{sx},{cy} L{ex},{cy} L{ex},{y2 - 4}" stroke="{t["kept"]}" '
        f'stroke-width="1.8" fill="none"/>'
    )
    p.append(f'<path d="M{ex},{y2 - 4} l-5,-8 l10,0 z" fill="{t["kept"]}"/>')
    label = "Insights re-reads the redacted turns, so re-analysis never re-runs ASR"
    lx = (xs[0] + cw + xs[1]) / 2 + 40
    p.append(
        f'<rect x="{lx - 6}" y="{cy - 13}" width="{len(label) * 6.9 + 12}" height="24" fill="{t["bg"]}"/>'
        f'<text x="{lx}" y="{cy + 4}" font-family="{SANS}" font-size="13" fill="{t["muted"]}">{esc(label)}</text>'
    )

    # Insights row
    lane(y2 - 24 + 0, "INSIGHTS", f"{f['insights']} stages · redacted turns in, call-level products out")
    for i, (numbers, title, lines) in enumerate(INSIGHTS_PHASES):
        lines = [line.format(**f) for line in lines]
        phase_card(p, t, xs[i], y2, cw, ch, numbers, title, lines)
    for i in range(2):
        arrow(p, t, xs[i] + cw, y2 + ch / 2, xs[i + 1] - 4, y2 + ch / 2)
    product_card(p, t, px, y2, pw, ch, "Call-level products",
                 ["gold_conversation_metrics", "gold_speech_insights"],
                 f"{f['forbidden']} raw-text column names barred")
    arrow(p, t, xs[2] + cw, y2 + ch / 2, px - 4, y2 + ch / 2)

    # ops band
    oy = y2 + ch + 30
    p.append(
        f'<rect x="{margin}" y="{oy}" width="{w - 2 * margin}" height="50" rx="10" fill="{t["card"]}" '
        f'stroke="{t["line"]}" stroke-width="1.2" stroke-dasharray="6 5"/>'
        f'<text x="{margin + 18}" y="{oy + 30}" font-family="{MONO}" font-size="13" fill="{t["ink"]}">'
        'ops_pipeline_runs · ops_file_status</text>'
        f'<text x="{margin + 318}" y="{oy + 30}" font-family="{SANS}" font-size="13" fill="{t["muted"]}">'
        'every stage records the run and each call&#8217;s status; one bad call is marked FAILED, the batch goes on</text>'
    )

    # footer: what CI checks, and what has not happened
    fy = oy + 50 + 34
    p.append(
        f'<text x="{margin}" y="{fy}" font-family="{SANS}" font-size="13" fill="{t["ink"]}">'
        f'<tspan font-weight="600" fill="{t["accent"]}">{f["tests"]} contract tests in CI</tspan>'
        f' check the {f["stages"]}-stage order, the Git paths, the {f["taxonomies"]} taxonomies, the gold-schema privacy guard and the synthetic WAV fixture.</text>'
        f'<text x="{margin}" y="{fy + 22}" font-family="{SANS}" font-size="13" fill="{t["muted"]}">'
        'The design as contracted: no Databricks run of this pipeline is recorded yet (docs/16_validation_record.md).</text>'
    )
    p.append("</svg>")
    return "\n".join(p)


def main() -> None:
    check_phases()
    IMG.mkdir(parents=True, exist_ok=True)
    for theme in ("light", "dark"):
        (IMG / f"how-it-works-{theme}.svg").write_text(diagram_svg(theme), encoding="utf-8")


if __name__ == "__main__":
    main()
