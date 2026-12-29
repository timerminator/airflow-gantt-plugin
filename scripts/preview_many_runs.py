"""Visual/behavioural check of the day chart with ~100 DAG runs on one day.

The demo deployment has only a few runs, so this script clones the existing
run rows in the browser DOM (no database changes!) to simulate a busy day with
100 runs: varied statuses, start times and durations. It then verifies that the
run list scrolls inside the card while the time axis stays sticky at the top
and the run labels stay sticky on the left (also when zoomed), and writes
preview screenshots to ``docs/screenshots``.

    python scripts/verify_many_runs.py
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

try:
    from playwright.sync_api import sync_playwright
except ImportError:  # pragma: no cover
    print("Playwright is not installed. Run: python -m pip install playwright", file=sys.stderr)
    raise SystemExit(2)


SYNTHETIC_JS = r"""
(total) => {
  const chart = document.getElementById('gantt-chart');
  const scroll = document.getElementById('gantt-scroll');
  const rows = Array.from(chart.querySelectorAll('.gantt-run-row'));
  if (!rows.length) { return {error: 'no run rows on the page'}; }
  const template = rows[0].cloneNode(true);
  rows.forEach((row) => row.remove());

  const dags = ['gantt_demo_etl', 'gantt_demo_ml', 'gantt_demo_failing', 'gantt_demo_orders',
                'gantt_demo_billing', 'gantt_demo_events', 'gantt_demo_export', 'gantt_demo_alerts'];
  const chip = chart.querySelector('.gantt-now-chip');
  const nowPct = chip ? parseFloat(chip.style.left) || 0 : 68;
  const nowMin = Math.max(60, Math.round(nowPct / 100 * 1440));

  let seed = 20261226;
  const rnd = () => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return seed / 0x7fffffff; };
  const fmt = (min) => {
    const h = Math.floor(min / 60) % 24;
    const m = Math.floor(min % 60);
    return String(h).padStart(2, '0') + ':' + String(m).padStart(2, '0');
  };

  const items = [];
  for (let i = 0; i < total; i += 1) {
    const state = i % 9 === 4 ? 'failed' : (i % 17 === 7 && nowMin > 60 ? 'running' : 'success');
    const duration = 2 + Math.floor(rnd() * 24);
    let start;
    let end;
    let width;
    if (state === 'running') {
      start = Math.max(0, nowMin - duration);
      end = nowMin;
      width = nowMin - start;
    } else {
      start = Math.floor(rnd() * (1439 - duration));
      end = start + duration;
      width = duration;
    }
    items.push({state, start, end, width, dag: dags[i % dags.length], duration});
  }
  items.sort((a, b) => a.start - b.start || a.dag.localeCompare(b.dag));

  const frag = document.createDocumentFragment();
  let active = 0;
  let failed = 0;
  const usedDags = new Set();
  items.forEach((item) => {
    const row = template.cloneNode(true);
    const label = row.querySelector('.gantt-run-label');
    label.className = 'gantt-lane-label gantt-run-label state-' + item.state;
    label.setAttribute('href', '#run-' + item.dag + '-' + item.start);
    label.querySelector('.gantt-run-dag').textContent = item.dag;
    const badge = label.querySelector('.gantt-badge');
    badge.className = 'gantt-badge state-' + item.state;
    badge.textContent = item.state;
    label.querySelector('.gantt-run-range').textContent =
      fmt(item.start) + (item.state === 'running' ? ' → сейчас' : ' – ' + fmt(item.end));
    const durMin = item.state === 'running' ? nowMin - item.start : item.width;
    const durText = durMin >= 60
      ? Math.floor(durMin / 60) + ' ч' + (durMin % 60 ? ' ' + (durMin % 60) + ' мин' : '')
      : durMin + ' мин';
    label.querySelector('.gantt-run-duration').textContent = durText;

    const bar = row.querySelector('.gantt-bar-run');
    bar.className = 'gantt-bar gantt-bar-run state-' + item.state;
    bar.removeAttribute('data-tip');
    bar.style.left = (item.start / 1440 * 100).toFixed(4) + '%';
    bar.style.width = (item.width / 1440 * 100).toFixed(4) + '%';
    bar.querySelector('.gantt-bar-label').textContent = durText;
    bar.setAttribute('href', label.getAttribute('href'));
    frag.appendChild(row);

    usedDags.add(item.dag);
    if (item.state === 'running') { active += 1; }
    if (item.state === 'failed') { failed += 1; }
  });
  chart.appendChild(frag);

  const legend = chart.closest('.gantt-card').querySelector('.gantt-legend');
  if (legend && active > 0 && !legend.querySelector('.state-running')) {
    const title = legend.querySelector('.gantt-legend-title');
    const item = document.createElement('span');
    item.className = 'gantt-legend-item state-running';
    const swatch = document.createElement('span');
    swatch.className = 'gantt-legend-swatch';
    swatch.setAttribute('aria-hidden', 'true');
    item.appendChild(swatch);
    item.appendChild(document.createTextNode('running'));
    title.insertAdjacentElement('afterend', item);
  }
  return {rows: chart.querySelectorAll('.gantt-run-row').length, active, failed, dags: usedDags.size};
}
"""


STICKY_JS = r"""
() => {
  const scroll = document.getElementById('gantt-scroll');
  const head = scroll.querySelector('.gantt-head');
  const label = scroll.querySelector('.gantt-run-row .gantt-run-label');
  const sr = scroll.getBoundingClientRect();
  const hr = head.getBoundingClientRect();
  const lr = label.getBoundingClientRect();
  return {
    scrollHeight: scroll.scrollHeight,
    clientHeight: scroll.clientHeight,
    scrollTop: Math.round(scroll.scrollTop),
    scrollLeft: Math.round(scroll.scrollLeft),
    headTop: Math.round(hr.top - sr.top),
    labelLeft: Math.round(lr.left - sr.left),
    scrollWidth: scroll.scrollWidth,
    clientWidth: scroll.clientWidth,
  };
}
"""


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--username", default="airflow")
    parser.add_argument("--password", default="airflow")
    parser.add_argument("--runs", type=int, default=100)
    parser.add_argument("--screenshots", default=str(Path(__file__).resolve().parents[1] / "docs" / "screenshots"))
    parser.add_argument("--channel", default="msedge")
    parser.add_argument("--headed", action="store_true")
    args = parser.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    shots = Path(args.screenshots)
    shots.mkdir(parents=True, exist_ok=True)
    passed: list[str] = []
    failed: list[str] = []

    def check(condition: bool, title: str, details: str = "") -> None:
        if condition:
            passed.append(title)
            print(f"  [OK]   {title}")
        else:
            failed.append(title + (f" — {details}" if details else ""))
            print(f"  [FAIL] {title}" + (f" — {details}" if details else ""))

    with sync_playwright() as pw:
        kwargs = {"headless": not args.headed}
        if args.channel:
            kwargs["channel"] = args.channel
        browser = pw.chromium.launch(**kwargs)
        context = browser.new_context(viewport={"width": 1600, "height": 1000}, locale="ru-RU")
        page = context.new_page()
        page.goto(f"{args.base_url.rstrip('/')}/login/", wait_until="domcontentloaded")
        page.fill("input[name=username]", args.username)
        page.fill("input[name=password]", args.password)
        page.click("input[type=submit], button[type=submit]")
        page.wait_for_url(lambda url: "/login" not in url, timeout=30000)
        page.goto(f"{args.base_url.rstrip('/')}/gantt/", wait_until="networkidle")
        page.wait_for_selector(".gantt-run-row", timeout=15000)
        page.wait_for_timeout(300)

        info = page.evaluate(SYNTHETIC_JS, args.runs)
        page.evaluate("() => window.__ganttDebug.refit()")
        page.wait_for_timeout(200)
        check(info.get("rows") == args.runs, f"Синтетическая лента из {args.runs} DAG-ранов построена", str(info))

        at_top = page.evaluate(STICKY_JS)
        check(at_top["scrollHeight"] > at_top["clientHeight"] + 100,
              "Список ранов прокручивается внутри карточки (scrollHeight > clientHeight)", str(at_top))
        check(at_top["clientHeight"] <= 840, "Высота ленты ограничена (не растягивает страницу на 100 строк)", f"clientHeight={at_top['clientHeight']}")
        dense = page.evaluate(
            "() => ({dense: document.querySelector('.gantt-page').classList.contains('gantt--dense'),"
            " rowH: window.__ganttDebug.getRowHeight()})"
        )
        check(dense["dense"] and dense["rowH"] >= 10,
              "На 100 ранах включён плотный режим авто-высоты строк", str(dense))

        # Vertical scroll: the time axis stays pinned to the top of the scroll area.
        page.evaluate("() => { const s = document.getElementById('gantt-scroll'); s.scrollTop = s.scrollHeight; }")
        page.wait_for_timeout(200)
        scrolled = page.evaluate(STICKY_JS)
        max_scroll = scrolled["scrollHeight"] - scrolled["clientHeight"]
        check(scrolled["scrollTop"] >= max_scroll - 2 and abs(scrolled["headTop"]) <= 1,
              "При вертикальной прокрутке шкала времени остаётся закреплённой сверху", f"headTop={scrolled['headTop']}, scrollTop={scrolled['scrollTop']}, max={max_scroll}")
        check(abs(scrolled["labelLeft"]) <= 1, "Подписи ранов закреплены слева", f"labelLeft={scrolled['labelLeft']}")
        page.screenshot(path=str(shots / "gantt-many-runs.png"), full_page=True)

        # Zoom 4x: horizontal scroll appears, row labels stick to the left edge.
        page.locator(".gantt-zoom-btn[data-zoom='4']").click()
        page.wait_for_timeout(350)
        # Scroll the run list to the evening runs so the bars are visible next to "now".
        page.evaluate(
            "() => { const s = document.getElementById('gantt-scroll'); s.scrollTop = Math.round((s.scrollHeight - s.clientHeight) * 0.82); }"
        )
        page.wait_for_timeout(200)
        zoomed = page.evaluate(STICKY_JS)
        check(zoomed["scrollWidth"] > zoomed["clientWidth"] * 2 and zoomed["scrollLeft"] > 0,
              "На масштабе 4× появляется горизонтальная прокрутка к области запусков", str(zoomed))
        check(abs(zoomed["labelLeft"]) <= 1 and abs(zoomed["headTop"]) <= 1,
              "На масштабе 4× закреплённые подписи и шкала остаются на месте", f"labelLeft={zoomed['labelLeft']}, headTop={zoomed['headTop']}")
        page.screenshot(path=str(shots / "gantt-many-runs-zoom4.png"), full_page=True)

        context.close()
        browser.close()

    print(f"\nИтог: {len(passed)} проверок пройдено, {len(failed)} провалено.")
    return 0 if not failed else 1


if __name__ == "__main__":
    raise SystemExit(main())
