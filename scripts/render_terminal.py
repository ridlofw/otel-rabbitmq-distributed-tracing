"""
render_terminal.py — merender keluaran terminal ASLI (teks) menjadi gambar PNG bergaya terminal
untuk dokumentasi laporan (docs/screenshots/).

    python scripts/render_terminal.py --title "..." --input file.txt --output docs/screenshots/x.png
"""

from __future__ import annotations

import argparse
import json
import textwrap

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Circle, FancyBboxPatch  # noqa: E402

BG, FG, BAR = "#0f1b2d", "#d8e1ec", "#1d2b42"
COLORS = {"prompt": "#e0a526", "INFO": "#58d68d", "ERROR": "#ff6b6b", "key": "#7fb3ff", "dim": "#8a9bb3"}


def colorize(line: str) -> str:
    if line.startswith("PS") or line.startswith("$ "):
        return COLORS["prompt"]
    if '"level": "ERROR"' in line or "ERROR" in line[:40]:
        return COLORS["ERROR"]
    if '"level": "INFO"' in line:
        return COLORS["INFO"]
    if line.startswith("#"):
        return COLORS["dim"]
    return FG


def pretty_json_lines(raw: str, width: int) -> list[tuple[str, str]]:
    out = []
    for line in raw.splitlines():
        s = line.strip()
        if s.startswith("{") and s.endswith("}"):
            try:
                obj = json.loads(s)
                s = json.dumps(obj, ensure_ascii=False)
            except json.JSONDecodeError:
                pass
        color = colorize(s)
        wrapped = textwrap.wrap(s, width=width, subsequent_indent="    ", break_long_words=True,
                                replace_whitespace=False) or [""]
        out.extend((w, color) for w in wrapped)
    return out


def render(title: str, text: str, output: str, width: int = 118) -> None:
    lines = pretty_json_lines(text, width)
    line_h = 0.205
    h = 0.75 + line_h * len(lines) + 0.35
    w = 0.0795 * width + 0.7
    fig = plt.figure(figsize=(w, h), dpi=170)
    ax = fig.add_axes((0, 0, 1, 1))
    ax.set_xlim(0, w)
    ax.set_ylim(0, h)
    ax.axis("off")
    ax.add_patch(FancyBboxPatch((0.05, 0.05), w - 0.1, h - 0.1, boxstyle="round,pad=0,rounding_size=0.12",
                                fc=BG, ec="#33476a", lw=1))
    ax.add_patch(FancyBboxPatch((0.05, h - 0.5), w - 0.1, 0.45, boxstyle="round,pad=0,rounding_size=0.12",
                                fc=BAR, ec="none"))
    for i, c in enumerate(("#ff5f56", "#ffbd2e", "#27c93f")):
        ax.add_patch(Circle((0.32 + i * 0.25, h - 0.275), 0.075, color=c))
    ax.text(w / 2, h - 0.275, title, ha="center", va="center", color="#c9d6e8", fontsize=9,
            family="DejaVu Sans")
    y = h - 0.75
    for line, color in lines:
        ax.text(0.3, y, line, ha="left", va="top", color=color, fontsize=8.2, family="DejaVu Sans Mono")
        y -= line_h
    fig.savefig(output, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--title", required=True)
    p.add_argument("--input", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--width", type=int, default=118)
    a = p.parse_args()
    with open(a.input, encoding="utf-8-sig") as f:
        render(a.title, f.read(), a.output, a.width)
    print("->", a.output)
