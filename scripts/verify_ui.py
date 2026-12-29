"""End-to-end UI check of the Gantt plugin in a real browser.

The script logs into Airflow (Playwright + installed Microsoft Edge / Chromium),
opens the Gantt page and verifies:

* the "Gantt" item is present in the Browse menu;
* today's page is opened by default and shows only compact DAG-run rows
  (no task rows / task bars on the main page);
* hovering a run bar shows the tooltip with run details (mouse and keyboard);
* zoom buttons enlarge the timeline and scroll to the runs;
* clicking a run opens a separate detail page with a Gantt chart of its tasks
  (task rows, task bars, tooltip with operator / try number, zoom, back link);
* every run on the main page has a working detail page;
* a missing run returns 404;
* choosing another date in the date picker reloads the chart for that day;
* a day without runs shows the empty state, with a way back to today;
* an invalid ``date`` query parameter falls back to today with an error.

Screenshots are written to ``docs/screenshots`` (override with --screenshots).

Install once and run:

    python -m pip install playwright
    python scripts/verify_ui.py --expected-runs 4

By default the script uses the already installed Edge (channel="msedge").
Pass --channel "" to use Playwright's bundled Chromium, or --channel chrome.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs, quote, urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

try:
    from playwright.sync_api import sync_playwright
except ImportError:  # pragma: no cover - depends on the local environment
    print("Playwright is not installed. Run: python -m pip install playwright", file=sys.stderr)
    raise SystemExit(2)

# Airflow 2.10.5 bundles main.js that unconditionally touches the login form
# (#username / #password) and throws "Cannot set properties of undefined
# (setting 'autocomplete')" on any page without that form, including its own
# UI pages. It is unrelated to the plugin, so those errors are reported
# separately instead of failing the check.
KNOWN_AIRFLOW_JS_NOISE = ("setting 'autocomplete')", "setting 'autocomplete'")

# A date guaranteed to have no runs in the fresh local deployment.
DEFAULT_EMPTY_DATE = "2025-01-01"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", default="http://localhost:8080", help="Airflow base URL")
    parser.add_argument("--username", default="airflow")
    parser.add_argument("--password", default="airflow")
    parser.add_argument("--screenshots", default=str(Path(__file__).resolve().parents[1] / "docs" / "screenshots"))
    parser.add_argument("--timezone", default="Asia/Yekaterinburg", help="Airflow default_timezone")
    parser.add_argument("--min-runs", type=int, default=0, help="Minimum number of runs expected today")
    parser.add_argument("--expected-runs", type=int, default=None, help="Exact number of runs expected today")
    parser.add_argument("--empty-date", default=DEFAULT_EMPTY_DATE, help="Date expected to have no runs (YYYY-MM-DD)")
    parser.add_argument("--channel", default="msedge", help="Browser channel: msedge, chrome or empty for bundled Chromium")
    parser.add_argument("--headed", action="store_true", help="Show the browser window")
    parser.add_argument("--json", action="store_true", help="Print a machine-readable summary")
    return parser.parse_args()


class Checker:
    def __init__(self) -> None:
        self.passed: list[str] = []
        self.failed: list[str] = []
        self.noise: list[str] = []

    def check(self, condition: bool, title: str, details: str = "") -> bool:
        if condition:
            self.passed.append(title)
            return True
        self.failed.append(title + (f" — {details}" if details else ""))
        return False

    def report(self) -> int:
        for title in self.passed:
            print(f"  [OK]   {title}")
        if self.noise:
            print(f"  [note] {len(self.noise)} unrelated Airflow JS warning(s) ignored:")
            for item in self.noise[:2]:
                print(f"         {item.splitlines()[0]}")
        for title in self.failed:
            print(f"  [FAIL] {title}")
        print(f"\nИтог: {len(self.passed)} проверок пройдено, {len(self.failed)} провалено.")
        return 0 if not self.failed else 1


def local_today(tz_name: str) -> str | None:
    try:
        return datetime.now(ZoneInfo(tz_name)).date().isoformat()
    except ZoneInfoNotFoundError:
        return None


def login(page, base_url: str, username: str, password: str) -> None:
    page.goto(f"{base_url}/login/", wait_until="domcontentloaded")
    page.fill("input[name=username]", username)
    page.fill("input[name=password]", password)
    page.click("input[type=submit], button[type=submit]")
    page.wait_for_url(lambda url: "/login" not in url, timeout=30000)
    page.wait_for_load_state("networkidle")


def run_link_info(href: str) -> dict[str, str]:
    parsed = urlparse(href)
    query = parse_qs(parsed.query)
    return {
        "href": href,
        "path": parsed.path,
        "dag_id": (query.get("dag_id") or [""])[0],
        "run_id": (query.get("run_id") or [""])[0],
        "date": (query.get("date") or [""])[0],
    }


def chart_width(page) -> float:
    return page.evaluate("document.getElementById('gantt-chart').getBoundingClientRect().width")


def zoom_state(page) -> dict:
    return page.evaluate(
        """() => ({
            zoom: window.__ganttDebug ? window.__ganttDebug.getZoom() : null,
            width: document.getElementById('gantt-chart').getBoundingClientRect().width,
            scrollLeft: document.getElementById('gantt-scroll').scrollLeft,
            active: document.querySelector('.gantt-zoom-btn.is-active')
                ? document.querySelector('.gantt-zoom-btn.is-active').getAttribute('data-zoom')
                : null,
            pressed: document.querySelector('.gantt-zoom-btn[data-zoom="4"]')
                ? document.querySelector('.gantt-zoom-btn[data-zoom="4"]').getAttribute('aria-pressed')
                : null,
        })"""
    )


def zoom_button(page, zoom: int):
    return page.locator(f".gantt-zoom-btn[data-zoom='{zoom}']")


def main() -> int:
    args = parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    base_url = args.base_url.rstrip("/")
    shots = Path(args.screenshots)
    shots.mkdir(parents=True, exist_ok=True)
    checker = Checker()
    summary: dict = {"base_url": base_url, "screenshots": [], "run_details": []}

    today = local_today(args.timezone)
    summary["expected_today"] = today
    print(f"Airflow: {base_url} | TZ: {args.timezone} | ожидаемая дата: {today or 'n/a'}")
    print(f"Скриншоты: {shots}\n")

    with sync_playwright() as pw:
        launch_kwargs = {"headless": not args.headed}
        if args.channel:
            launch_kwargs["channel"] = args.channel
        browser = pw.chromium.launch(**launch_kwargs)
        context = browser.new_context(viewport={"width": 1600, "height": 1000}, locale="ru-RU")
        page = context.new_page()

        console_errors: list[str] = []
        page_errors: list[str] = []

        def on_console(msg):
            if msg.type == "error":
                console_errors.append(msg.text)

        def on_pageerror(exc):
            page_errors.append(str(exc))

        page.on("console", on_console)
        page.on("pageerror", on_pageerror)

        def shot(name: str, full_page: bool = True) -> None:
            path = shots / name
            page.screenshot(path=str(path), full_page=full_page)
            summary["screenshots"].append(str(path))

        def open_detail_checks(detail: dict[str, str], shot_name: str | None = None) -> bool:
            """Verify an already opened run detail page. Returns True when usable."""
            page.wait_for_selector(".gantt-detail-page", timeout=15000)
            page.wait_for_timeout(250)
            dag_id = detail["dag_id"]
            run_id = detail["run_id"]
            title = page.locator("h1.gantt-run-title").inner_text().strip()
            run_id_text = page.locator(".gantt-run-id").inner_text().strip()
            rows = page.locator(".gantt-task-row").count()
            bars = page.locator(".gantt-bar-task").count()
            state_badge = page.locator(".gantt-run-meta .gantt-badge").inner_text().strip()
            ticks = [t.strip() for t in page.locator(".gantt-tick").all_inner_texts()]
            legend = page.locator(".gantt-legend-item").all_inner_texts()
            back_href = page.locator(".gantt-back").get_attribute("href") or ""

            info = {
                "dag_id": dag_id,
                "run_id": run_id,
                "title": title,
                "task_rows": rows,
                "task_bars": bars,
                "state": state_badge,
                "ticks": ticks,
                "legend": legend,
                "back_href": back_href,
            }
            summary["run_details"].append(info)

            ok = True
            ok &= checker.check(title == dag_id, f"Детальная страница {dag_id}: заголовок — dag_id", title)
            ok &= checker.check(run_id in run_id_text, f"Детальная страница {dag_id}: показан run_id", run_id_text)
            ok &= checker.check(rows > 0, f"Детальная страница {dag_id}: есть строки задач (диаграмма Ганта задач)", f"строк={rows}")
            ok &= checker.check(bars > 0, f"Детальная страница {dag_id}: есть полосы задач", f"полос={bars}")
            ok &= checker.check(bool(state_badge), f"Детальная страница {dag_id}: статус запуска показан в шапке карточки", state_badge)
            ok &= checker.check(len(ticks) == 5, f"Детальная страница {dag_id}: шкала из 5 меток по окну запуска", str(ticks))
            ok &= checker.check(len(legend) > 0, f"Детальная страница {dag_id}: есть легенда статусов задач", str(legend))
            ok &= checker.check(page.locator(".gantt-alert").count() == 0,
                                f"Детальная страница {dag_id}: без сообщений об ошибках")
            ok &= checker.check(page.locator(".gantt-hero").count() == 0,
                                f"Детальная страница {dag_id}: верхняя панель (hero) убрана")
            ok &= checker.check(page.locator(".gantt-stats").count() == 0,
                                f"Детальная страница {dag_id}: панель сводки по задачам убрана")
            ok &= checker.check(back_href.startswith("/gantt/") and f"date={today}" in back_href,
                                f"Детальная страница {dag_id}: ссылка «назад» ведёт к диаграмме дня", back_href)
            if shot_name:
                shot(shot_name)
            return bool(ok)

        try:
            login(page, base_url, args.username, args.password)
            checker.check(True, "Вход в Airflow выполнен")

            # ---------------------------------------------------------- today
            page.goto(f"{base_url}/gantt/", wait_until="networkidle")
            page.wait_for_selector(".gantt-page", timeout=20000)
            page.wait_for_timeout(350)

            menu_links = page.locator('a[href="/gantt/"]')
            checker.check(menu_links.count() >= 1, "Пункт меню «Gantt» присутствует в навигации")
            menu_text = " ".join(menu_links.all_inner_texts()).strip()
            checker.check("Gantt" in menu_text, "Пункт меню подписан «Gantt»", menu_text)

            heading = page.locator("h1.gantt-card-title").inner_text().strip()
            checker.check("Лента DAG-ранов" in heading, "Заголовок страницы — «Лента DAG-ранов»", heading)
            checker.check(page.locator(".gantt-hero").count() == 0, "Верхняя панель (hero) на главной странице убрана")
            tools_ok = page.evaluate(
                """() => {
                    const head = document.querySelector('.gantt-card--main .gantt-card-head');
                    const form = document.getElementById('gantt-date-form');
                    const zoom = head ? head.querySelector('.gantt-zoom') : null;
                    if (!head || !form || !zoom) { return false; }
                    const fr = form.getBoundingClientRect();
                    const zr = zoom.getBoundingClientRect();
                    const hr = head.getBoundingClientRect();
                    // Date picker and zoom are in the card header, on the same row (next to each other).
                    return head.contains(form) && form.contains(document.getElementById('gantt-date'))
                        && Math.abs(fr.bottom - zr.bottom) <= 4 && fr.right <= zr.left + 2
                        && fr.top >= hr.top - 1 && zr.right <= hr.right + 1;
                }"""
            )
            checker.check(tools_ok, "Дата построения диаграммы перенесена в шапку ленты DAG-ранов рядом с масштабом")

            legend_layout_js = """() => {
                const head = document.querySelector('.gantt-card--main .gantt-card-head');
                const form = document.getElementById('gantt-date-form');
                const label = form ? form.querySelector('.gantt-date-label') : null;
                const dateRow = form ? form.querySelector('.gantt-date-row') : null;
                const dateInput = document.getElementById('gantt-date');
                const legend = head ? head.querySelector('.gantt-card-tools > .gantt-legend') : null;
                const scroll = document.getElementById('gantt-scroll');
                if (!head || !form || !label || !dateRow || !dateInput || !legend || !scroll) {
                    return {ok: false, reason: 'missing elements'};
                }
                const lr = label.getBoundingClientRect();
                const rr = dateRow.getBoundingClientRect();
                const ir = dateInput.getBoundingClientRect();
                const gr = legend.getBoundingClientRect();
                const fr = form.getBoundingClientRect();
                const hr = head.getBoundingClientRect();
                const sr = scroll.getBoundingClientRect();
                const title = legend.querySelector('.gantt-legend-title');
                const oldPlace = document.querySelectorAll('.gantt-card--main > .gantt-legend').length;
                // «Дата построения диаграммы» is directly above the date controls inside the form.
                const labelAboveControls = Math.abs(lr.left - rr.left) <= 2
                    && lr.bottom <= rr.top + 1 && rr.top - lr.bottom <= 10
                    && lr.bottom <= ir.top + 1
                    && lr.left >= fr.left - 1 && lr.right <= fr.right + 1;
                // The status legend is outside the form, to the left of the date block, at label height.
                const legendLeft = !form.contains(legend) && head.contains(legend)
                    && gr.right <= fr.left - 2 && gr.right <= lr.left - 2 && gr.right <= rr.left - 2
                    && Math.abs(gr.top - lr.top) <= 6 && gr.bottom <= rr.top + 1;
                return {
                    ok: labelAboveControls && legendLeft && oldPlace === 0
                        && Math.abs(sr.top - hr.bottom) <= 1,
                    labelAboveControls: labelAboveControls,
                    legendLeft: legendLeft,
                    legend: [Math.round(gr.left), Math.round(gr.top), Math.round(gr.width), Math.round(gr.height)],
                    label: [Math.round(lr.left), Math.round(lr.top), Math.round(lr.right), Math.round(lr.bottom)],
                    dateRow: [Math.round(rr.left), Math.round(rr.top), Math.round(rr.right), Math.round(rr.bottom)],
                    form: [Math.round(fr.left), Math.round(fr.top), Math.round(fr.right), Math.round(fr.bottom)],
                    headH: Math.round(hr.height),
                    headBottomToScroll: Math.round(sr.top - hr.bottom),
                    outside: oldPlace,
                    title: title ? title.textContent.trim() : null,
                };
            }"""
            legend_layout = page.evaluate(legend_layout_js)
            checker.check(bool(legend_layout.get("ok")),
                          "Легенда «Статусы: …» слева от блока даты, а «Дата построения диаграммы» — прямо над контролами даты",
                          str(legend_layout))
            checker.check(legend_layout.get("title") == "Статусы:",
                          "В легенде возле даты сохранён заголовок «Статусы:»", str(legend_layout.get("title")))
            checker.check(legend_layout.get("headH", 999) <= 100,
                          "Шапка ленты стала компактнее (высота ≤ 100 px при ширине 1600 px)",
                          f"headH={legend_layout.get('headH')}, зазор до ленты={legend_layout.get('headBottomToScroll')}")

            # On desktop/laptop widths (without the extra "Сегодня" button, i.e. today's page)
            # the legend stays to the left of the date block, never between the label and the date controls.
            legend_left_failures = []
            try:
                for width in (1440, 1366, 1280, 1024, 900):
                    page.set_viewport_size({"width": width, "height": 1000})
                    page.wait_for_timeout(140)
                    res = page.evaluate(legend_layout_js)
                    if not res.get("ok"):
                        legend_left_failures.append(f"{width}px: {res}")
            finally:
                page.set_viewport_size({"width": 1600, "height": 1000})
                page.wait_for_timeout(250)
            checker.check(not legend_left_failures,
                          "На ширинах 1440…900 px легенда слева от блока даты, а подпись «Дата построения диаграммы» — прямо над выбором даты",
                          "; ".join(legend_left_failures))

            # Responsive layout: date picker and zoom must stay on ONE row on laptop/tablet widths
            # (previously at <=991px the date form took a full row and zoom dropped underneath).
            layout_js = """(withToday) => {
                const head = document.querySelector('.gantt-card--main .gantt-card-head');
                const form = document.getElementById('gantt-date-form');
                const zoom = head ? head.querySelector('.gantt-zoom') : null;
                if (!head || !form || !zoom) { return {ok: false, reason: 'controls missing'}; }
                const dateRow = form.querySelector('.gantt-date-row');
                const label = form.querySelector('.gantt-date-label');
                const legend = head.querySelector('.gantt-card-tools > .gantt-legend');
                const dateInput = document.getElementById('gantt-date');
                let ghost = null;
                if (withToday) {
                    ghost = document.createElement('a');
                    ghost.className = 'gantt-btn gantt-btn-ghost';
                    ghost.innerHTML = '<i class="fa fa-calendar-check-o" aria-hidden="true"></i><span>Сегодня</span>';
                    dateRow.appendChild(ghost);
                }
                const fr = form.getBoundingClientRect();
                const zr = zoom.getBoundingClientRect();
                const hr = head.getBoundingClientRect();
                const rr = dateRow.getBoundingClientRect();
                const lr = dateRow.lastElementChild.getBoundingClientRect();
                const lab = label ? label.getBoundingClientRect() : null;
                const ir = dateInput ? dateInput.getBoundingClientRect() : null;
                const gr = legend ? legend.getBoundingClientRect() : null;
                // The date label stays directly above the controls even when «Сегодня» is added.
                const labelOk = !!lab && !!ir && lab.bottom <= rr.top + 1 && rr.top - lab.bottom <= 10
                    && Math.abs(lab.left - rr.left) <= 2 && lab.bottom <= ir.top + 1;
                // The legend is either left of the date block or wrapped above it — never over/between controls.
                const legendOk = !legend || (gr.bottom <= lab.top - 1 || gr.right <= fr.left - 2);
                const res = {
                    ok: Math.abs(fr.bottom - zr.bottom) <= 4 && Math.abs(fr.top - zr.top) <= 20
                        && fr.right <= zr.left + 2 && fr.left >= hr.left - 1 && zr.right <= hr.right + 1
                        && zr.bottom <= hr.bottom + 1 && Math.abs(lr.top - rr.top) <= 2 && labelOk && legendOk,
                    form: [Math.round(fr.left), Math.round(fr.top), Math.round(fr.width), Math.round(fr.height)],
                    zoom: [Math.round(zr.left), Math.round(zr.top), Math.round(zr.width), Math.round(zr.height)],
                    head: [Math.round(hr.left), Math.round(hr.right)],
                    legendOk: legendOk,
                    labelOk: labelOk,
                    dateRowH: Math.round(rr.height),
                };
                if (ghost) { ghost.remove(); }
                res.docWidth = document.documentElement.scrollWidth;
                res.vw = window.innerWidth;
                return res;
            }"""
            responsive_failures = []
            try:
                for width, with_today in ((1440, False), (1280, False), (1024, False), (900, False), (768, False),
                                          (1280, True), (1024, True), (900, True), (768, True)):
                    page.set_viewport_size({"width": width, "height": 1000})
                    page.wait_for_timeout(140)
                    res = page.evaluate(layout_js, with_today)
                    if not (res.get("ok") and res.get("docWidth", 1) <= res.get("vw", 0)):
                        label = f"{width}px" + (" + «Сегодня»" if with_today else "")
                        responsive_failures.append(f"{label}: {res}")
            finally:
                page.set_viewport_size({"width": 1600, "height": 1000})
                page.wait_for_timeout(250)
            checker.check(not responsive_failures,
                          "На ширинах 1440…768 px (в т.ч. с кнопкой «Сегодня») дата и масштаб в одной строке, подпись даты прямо над контролами, легенда их не перекрывает, без переполнения",
                          "; ".join(responsive_failures))

            date_value = page.locator("#gantt-date").input_value()
            if today:
                checker.check(date_value == today, "По умолчанию выбрана сегодняшняя дата в TZ Airflow", f"{date_value} != {today}")
            else:
                checker.check(len(date_value) == 10, "Поле даты заполнено", date_value)
            summary["selected_date"] = date_value

            run_rows = page.locator(".gantt-run-row")
            run_count = run_rows.count()
            summary["runs"] = run_count
            run_bars = page.locator(".gantt-bar-run")
            run_bar_count = run_bars.count()
            all_bars = page.locator(".gantt-bar").count()
            task_rows_main = page.locator(".gantt-task-row").count()
            task_tracks_main = page.locator(".gantt-task-track").count()
            summary["run_bars"] = run_bar_count

            if args.expected_runs is not None:
                checker.check(run_count == args.expected_runs, f"На диаграмме {args.expected_runs} DAG-рана", f"найдено {run_count}")
            if args.min_runs:
                checker.check(run_count >= args.min_runs, f"На диаграмме не менее {args.min_runs} DAG-ранов", f"найдено {run_count}")
            checker.check(run_count > 0 and run_bar_count > 0, "Диаграмма отрисована: есть строки и полосы DAG-ранов", f"строк={run_count}, полос={run_bar_count}")
            checker.check(page.locator(".gantt-stats").count() == 0,
                          "На главной странице нет панели сводки (DAG-ранов / уникальных DAG / активных / с ошибкой)")
            checker.check(task_rows_main == 0 and task_tracks_main == 0,
                          "На главной странице нет строк задач — только DAG-раны", f"строк задач={task_rows_main}, треков={task_tracks_main}")
            checker.check(all_bars == run_bar_count and run_bar_count == run_count,
                          "Все полосы на главной странице — полосы DAG-ранов", f"всего полос={all_bars}, полос ранов={run_bar_count}")

            legend_items = page.locator(".gantt-legend-item").all_inner_texts()
            checker.check(any("success" in item.lower() for item in legend_items), "В легенде есть статус success", str(legend_items))
            checker.check(any("failed" in item.lower() for item in legend_items), "В легенде есть статус failed", str(legend_items))
            badges = [text.strip().lower() for text in page.locator(".gantt-run-row .gantt-badge").all_inner_texts()]
            summary["run_states"] = badges
            checker.check("success" in badges, "Есть успешный DAG-ран", str(badges))
            checker.check("failed" in badges, "Есть упавший DAG-ран", str(badges))
            if any(state == "running" for state in badges):
                checker.check(page.locator(".gantt-bar-run.state-running").count() >= 1,
                              "Выполняющийся ран показан штрихованной полосой running")

            checker.check(page.locator(".gantt-now-chip").count() == 1, "Для сегодняшнего дня показан маркер текущего времени")
            checker.check(page.locator(".gantt-legend-now").count() == 1, "В легенде есть отметка «сейчас»")
            checker.check(page.locator('link[href*="/gantt/assets/gantt.css"]').count() == 1, "CSS плагина подключён")
            checker.check(page.locator('script[src*="/gantt/assets/gantt.js"]').count() == 1, "JS плагина подключён")

            tick_labels = [t.strip() for t in page.locator(".gantt-tick").all_inner_texts()]
            checker.check(
                len(tick_labels) == 13 and tick_labels[0] == "00:00" and tick_labels[-1] == "24:00",
                "Шкала времени: 13 меток от 00:00 до 24:00 с шагом 2 часа",
                str(tick_labels),
            )

            # Compact rows: the run label link and the run bar link both open the detail page.
            hrefs = page.eval_on_selector_all(".gantt-run-label", "els => els.map(e => e.getAttribute('href') || '')")
            bar_hrefs = page.eval_on_selector_all(".gantt-bar-run", "els => els.map(e => e.getAttribute('href') || '')")
            run_links = [run_link_info(href) for href in hrefs]
            summary["run_links"] = run_links
            checker.check(
                len(run_links) == run_count
                and all(link["path"] == "/gantt/run/" and link["dag_id"] and link["run_id"] for link in run_links),
                "Каждая строка рана ссылается на страницу детализации /gantt/run/",
                str(run_links[:2]),
            )
            checker.check(
                len(bar_hrefs) == run_count and all(href == hrefs[i] for i, href in enumerate(bar_hrefs) if i < len(hrefs)),
                "Каждая полоса рана ведёт на ту же страницу детализации",
            )

            # Geometry sanity: bars are positioned by percentage inside tracks.
            geometry = page.evaluate(
                """() => Array.from(document.querySelectorAll('.gantt-bar')).slice(0, 12).map(el => {
                    const r = el.getBoundingClientRect();
                    return {w: r.width, h: r.height, left: el.style.left, width: el.style.width};
                })"""
            )
            checker.check(all(g["w"] > 0 and g["h"] > 0 for g in geometry), "Все проверенные полосы ранов имеют ненулевой размер", str(geometry))

            shot("gantt-today.png")

            # ----------------------------------------------- run tooltip (mouse)
            first_run_bar = run_bars.first
            first_run_bar.hover()
            page.wait_for_selector(".gantt-tooltip.is-visible", timeout=5000)
            tooltip_text = page.locator(".gantt-tooltip").inner_text()
            summary["tooltip"] = tooltip_text.replace("\n", " | ")[:300]
            checker.check(
                "Тип запуска" in tooltip_text and "Статус" in tooltip_text and "Старт" in tooltip_text and "Длительность" in tooltip_text,
                "Тултип полосы рана показывает тип запуска, статус, старт и длительность",
                tooltip_text[:140],
            )
            first_link = run_links[0] if run_links else {"dag_id": "", "run_id": ""}
            checker.check(first_link["dag_id"] in tooltip_text and first_link["run_id"] in tooltip_text,
                          "Тултип рана содержит dag_id и run_id", tooltip_text[:120])
            page.wait_for_timeout(250)  # let the tooltip fade-in animation finish for the screenshot
            shot("gantt-tooltip.png", full_page=False)

            # Tooltip from the keyboard: focus the same run bar.
            page.mouse.move(5, 5)
            page.wait_for_timeout(150)
            checker.check(page.locator(".gantt-tooltip.is-visible").count() == 0, "Тултип скрывается при уходе курсора")
            first_run_bar.focus()
            page.wait_for_selector(".gantt-tooltip.is-visible", timeout=5000)
            kb_tip = page.locator(".gantt-tooltip").inner_text()
            checker.check("Тип запуска" in kb_tip, "Тултип рана открывается с клавиатуры (по фокусу)", kb_tip[:100])
            page.keyboard.press("Escape")
            page.wait_for_timeout(150)
            checker.check(page.locator(".gantt-tooltip.is-visible").count() == 0, "Тултип закрывается клавишей Escape")

            # ---------------------------------------------------------- zoom
            zoom_button(page, 1).click()
            page.wait_for_timeout(200)
            width_1x = chart_width(page)
            zoom_button(page, 4).click()
            page.wait_for_timeout(300)
            z4 = zoom_state(page)
            summary["zoom_4x"] = z4
            checker.check(z4["zoom"] == 4 and z4["active"] == "4" and z4["pressed"] == "true",
                          "Кнопка масштаба 4× активируется", str(z4))
            checker.check(z4["width"] > width_1x * 1.5, "Масштаб 4× увеличивает ширину диаграммы", f"{z4['width']:.0f} vs {width_1x:.0f}")
            checker.check(z4["scrollLeft"] > 0, "При масштабировании лента прокручивается к области запусков", str(z4["scrollLeft"]))

            zoom_button(page, 12).click()
            page.wait_for_timeout(250)
            z12 = page.evaluate("({zoom: window.__ganttDebug.getZoom(), width: document.getElementById('gantt-chart').getBoundingClientRect().width})")
            checker.check(z12["zoom"] == 12 and z12["width"] > z4["width"], "Масштаб 12× увеличивает диаграмму сильнее", str(z12))

            zoom_button(page, 24).click()
            page.wait_for_timeout(250)
            z24 = page.evaluate("({zoom: window.__ganttDebug.getZoom(), width: document.getElementById('gantt-chart').getBoundingClientRect().width})")
            checker.check(z24["zoom"] == 24 and z24["width"] > z12["width"], "Масштаб 24× увеличивает диаграмму сильнее", str(z24))
            labeled_bars = page.locator(".gantt-bar.has-label").count()
            checker.check(labeled_bars > 0, "На максимальном масштабе на широких полосах ранов видны подписи длительности", f"подписанных полос={labeled_bars}")

            zoom_button(page, 1).click()
            page.wait_for_timeout(200)
            reset = page.evaluate("({scrollLeft: document.getElementById('gantt-scroll').scrollLeft, width: document.getElementById('gantt-chart').getBoundingClientRect().width})")
            checker.check(reset["scrollLeft"] == 0 and abs(reset["width"] - width_1x) < 2, "Кнопка 1× возвращает исходный масштаб", str(reset))

            # Auto-fit: a busy day (50+ runs) must fit on screen without inner scrolling.
            fit_info = page.evaluate(
                """() => {
                    const s = document.getElementById('gantt-scroll');
                    const rows = document.querySelectorAll('.gantt-run-row');
                    const last = rows[rows.length - 1].getBoundingClientRect();
                    const sr = s.getBoundingClientRect();
                    return {count: rows.length, lastBottom: Math.round(last.bottom),
                            clientBottom: Math.round(sr.top + s.clientHeight), vh: window.innerHeight,
                            rowH: window.__ganttDebug.getRowHeight()};
                }"""
            )
            summary["auto_fit"] = fit_info
            if run_count >= 50:
                checker.check(fit_info["lastBottom"] <= fit_info["clientBottom"] + 1 and fit_info["lastBottom"] <= fit_info["vh"],
                              f"Все {run_count} ранов помещаются на экране без прокрутки списка (авто-высота строк)",
                              str(fit_info))

            # ------------------------- click a failed run -> separate detail page
            failed_rows = page.locator(".gantt-run-row:has(.gantt-badge.state-failed)")
            checker.check(failed_rows.count() >= 1, "На главной странице есть строка упавшего DAG-рана")
            # Prefer the showcase failing DAG: on a seeded day other DAGs may
            # have failed runs too, and they have a different task count.
            failing_rows = failed_rows.filter(has_text="gantt_demo_failing")
            failed_target = failing_rows.first if failing_rows.count() else failed_rows.first
            failed_href = failed_target.locator(".gantt-run-label").get_attribute("href") or ""
            failed_link = run_link_info(failed_href)
            failed_target.locator(".gantt-run-label").click()
            page.wait_for_url(lambda url: "/gantt/run/" in url, timeout=15000)
            page.wait_for_load_state("networkidle")
            checker.check(failed_link["dag_id"] in page.url and "run_id=" in page.url,
                          "Клик по строке DAG-рана открывает отдельную страницу детализации", page.url)

            checker.check(page.locator(".gantt-page.gantt-detail-page").count() == 1, "Открыта отдельная страница детализации (gantt-detail-page)")
            checker.check(page.locator(".gantt-run-row").count() == 0, "На странице детализации нет ленты ранов — только задачи")
            open_detail_checks(failed_link, shot_name="gantt-run-failing.png")

            detail_badge = page.locator(".gantt-run-meta .gantt-badge").inner_text().strip().lower()
            checker.check(detail_badge == "failed", "На детальной странице упавшего рана статус failed", detail_badge)
            detail_legend = [t.lower() for t in page.locator(".gantt-legend-item").all_inner_texts()]
            checker.check(any("failed" in t for t in detail_legend), "В легенде задач есть статус failed", str(detail_legend))
            checker.check(page.locator(".gantt--now").count() == 0, "Для завершённого рана линия «сейчас» не показывается")
            detail_task_rows = page.locator(".gantt-task-row").count()
            detail_bars = page.locator(".gantt-bar-task").count()
            if failed_link["dag_id"] == "gantt_demo_failing":
                checker.check(detail_task_rows == 4, "У демо-рана с ошибкой 4 задачи в таблице", f"строк={detail_task_rows}")
            else:
                checker.check(detail_task_rows > 0, "У упавшего рана есть строки задач", f"строк={detail_task_rows}")
            checker.check(detail_bars >= 3, "У демо-рана с ошибкой есть полосы задач (включая failed)", f"полос={detail_bars}")

            # Task tooltip: mouse + keyboard.
            first_task_bar = page.locator(".gantt-bar-task").first
            first_task_bar.hover()
            page.wait_for_selector(".gantt-tooltip.is-visible", timeout=5000)
            task_tip = page.locator(".gantt-tooltip").inner_text()
            summary["task_tooltip"] = task_tip.replace("\n", " | ")[:300]
            checker.check(
                "Оператор" in task_tip and "Попытка" in task_tip and "Статус" in task_tip and "Длительность" in task_tip,
                "Тултип полосы задачи показывает оператор, попытку, статус и длительность",
                task_tip[:140],
            )
            checker.check(failed_link["dag_id"] in task_tip and failed_link["run_id"] in task_tip,
                          "Тултип задачи содержит dag_id и run_id", task_tip[:120])
            page.wait_for_timeout(250)
            shot("gantt-run-tooltip.png", full_page=False)

            page.mouse.move(5, 5)
            page.wait_for_timeout(150)
            page.locator(".gantt-bar-task").nth(min(1, detail_bars - 1)).focus()
            page.wait_for_selector(".gantt-tooltip.is-visible", timeout=5000)
            kb_task_tip = page.locator(".gantt-tooltip").inner_text()
            checker.check("Оператор" in kb_task_tip, "Тултип задачи открывается с клавиатуры (по фокусу)", kb_task_tip[:100])
            page.keyboard.press("Escape")
            page.wait_for_timeout(150)
            checker.check(page.locator(".gantt-tooltip.is-visible").count() == 0, "Тултип задачи закрывается клавишей Escape")

            # Zoom on the detail page.
            zoom_button(page, 1).click()
            page.wait_for_timeout(200)
            detail_w1 = chart_width(page)
            zoom_button(page, 4).click()
            page.wait_for_timeout(300)
            dz4 = zoom_state(page)
            checker.check(dz4["zoom"] == 4 and dz4["width"] > detail_w1 * 1.5 and dz4["scrollLeft"] > 0,
                          "Масштаб 4× работает и на диаграмме задач детальной страницы", str(dz4))
            zoom_button(page, 1).click()
            page.wait_for_timeout(200)
            checker.check(abs(chart_width(page) - detail_w1) < 2, "Кнопка 1× возвращает исходный масштаб диаграммы задач")

            # Back link returns to the day chart for the same date.
            back_href = page.locator(".gantt-back").get_attribute("href") or ""
            page.locator(".gantt-back").click()
            page.wait_for_url(lambda url: "/gantt/run/" not in url and "/gantt/" in url, timeout=15000)
            page.wait_for_load_state("networkidle")
            page.wait_for_selector(".gantt-run-row", timeout=10000)
            back_path = urlparse(page.url)
            back_query = parse_qs(back_path.query)
            checker.check(
                back_path.path == "/gantt/" and (back_query.get("date") or [""])[0] == date_value,
                "Ссылка «К диаграмме за …» возвращает на главную диаграмму с той же датой",
                f"{back_href} -> {page.url}",
            )
            checker.check(page.locator(".gantt-run-row").count() == run_count and page.locator(".gantt-task-row").count() == 0,
                          "После возврата снова показана лента только DAG-ранов")

            # ------------------------------------- every run has a detail page
            for link in run_links:
                if link["run_id"] == failed_link["run_id"] and link["dag_id"] == failed_link["dag_id"]:
                    continue
                page.goto(f"{base_url}{link['href']}", wait_until="networkidle")
                shot_name = None
                if link["dag_id"] == "gantt_demo_etl" and not any(d["dag_id"] == "gantt_demo_etl" for d in summary["run_details"]):
                    shot_name = "gantt-run-etl.png"
                elif link["dag_id"] == "gantt_demo_ml" and not any(d["dag_id"] == "gantt_demo_ml" for d in summary["run_details"]):
                    shot_name = "gantt-run-ml.png"
                open_detail_checks(link, shot_name=shot_name)

            checker.check(len(summary["run_details"]) == run_count, "У каждого DAG-рана со главной страницы открылась своя детальная страница",
                          f"открыто={len(summary['run_details'])}, ранов={run_count}")

            # Parallel branches in gantt_demo_ml overlap in time (feature_join etc.).
            ml_info = next((d for d in summary["run_details"] if d["dag_id"] == "gantt_demo_ml"), None)
            if ml_info:
                checker.check(ml_info["task_rows"] == 6, "У демо-рана gantt_demo_ml 6 задач", str(ml_info))
            etl_info = next((d for d in summary["run_details"] if d["dag_id"] == "gantt_demo_etl"), None)
            if etl_info:
                checker.check(etl_info["task_rows"] == 4, "У демо-рана gantt_demo_etl 4 задачи", str(etl_info))

            # ------------------------- task SQL Gantt page (/gantt/task/)
            sql_link = next((link for link in run_links if link["dag_id"] == "gantt_demo_sql"), None)
            if sql_link:
                page.goto(f"{base_url}{sql_link['href']}", wait_until="networkidle")
                page.wait_for_selector(".gantt-task-row", timeout=15000)
                first_task_label = page.locator("a.gantt-task-label").first
                task_href = first_task_label.get_attribute("href") or ""
                checker.check("/gantt/task/" in task_href and "task_id=" in task_href,
                              "Строка задачи ведёт на страницу SQL-запросов", task_href)
                first_task_label.click()
                page.wait_for_url(lambda url: "/gantt/task/" in url, timeout=15000)
                page.wait_for_load_state("networkidle")
                page.wait_for_selector(".gantt-sql-page", timeout=15000)
                q_rows = page.locator(".gantt-query-row").count()
                q_bars = page.locator(".gantt-bar-query").count()
                q_ticks = page.locator(".gantt-tick").count()
                checker.check(q_rows > 0 and q_bars > 0,
                              "На странице SQL-запросов есть строки и полосы запросов", f"rows={q_rows}, bars={q_bars}")
                checker.check(q_ticks == 5, "Шкала страницы SQL-запросов — 5 меток окна задачи", str(q_ticks))
                checker.check(page.locator(".gantt-hero").count() == 0 and page.locator(".gantt-stats").count() == 0,
                              "Страница SQL-запросов без лишних панелей")
                page.locator(".gantt-bar-query").first.hover()
                page.wait_for_selector(".gantt-tooltip.is-visible", timeout=5000)
                sql_tip = page.locator(".gantt-tooltip").inner_text()
                summary["sql_tooltip"] = sql_tip.replace("\n", " | ")[:300]
                checker.check("SQL" in sql_tip and "SELECT" in sql_tip and "Длительность" in sql_tip,
                              "Тултип полосы запроса показывает SQL и длительность", sql_tip[:140])
                page.keyboard.press("Escape")
                page.wait_for_timeout(150)
                sql_w1 = chart_width(page)
                zoom_button(page, 4).click()
                page.wait_for_timeout(300)
                sz4 = zoom_state(page)
                checker.check(sz4["zoom"] == 4 and sz4["width"] > sql_w1 * 1.5,
                              "Масштаб 4× работает на странице SQL-запросов", str(sz4))
                zoom_button(page, 1).click()
                page.wait_for_timeout(200)
                shot("gantt-task-sql.png")

                # Impala execution graph page (/gantt/query/) from a query with queryid.
                graph_link = page.locator("a.gantt-query-label").first
                graph_href = graph_link.get_attribute("href") or ""
                checker.check("/gantt/impala/" in graph_href and "queryid=" in graph_href,
                              "Строка SQL-запроса с queryid ведёт на граф выполнения", graph_href)
                graph_link.click()
                page.wait_for_url(lambda url: "/gantt/impala/" in url, timeout=15000)
                page.wait_for_selector("#network canvas", timeout=20000)
                graph_payload = page.evaluate(
                    "() => { const el = document.getElementById('profile-data');"
                    " const p = JSON.parse(el.textContent);"
                    " return {queries: p.queries.length, nodes: p.queries[0].nodes.length,"
                    " edges: p.queries[0].edges.length, id: p.queries[0].id}; }"
                )
                summary["impala_graph"] = graph_payload
                checker.check(graph_payload["nodes"] > 0 and graph_payload["edges"] > 0,
                              "Граф Impala построен: узлы и рёбра в payload", str(graph_payload))
                checker.check(bool(page.locator("#queryId").inner_text().strip()),
                              "На странице графа показан query id")
                graph_back = page.locator('a[href*="/gantt/task/"]').first
                checker.check(graph_back.count() == 1, "На странице графа есть ссылка возврата к SQL-запросам")
                # Node/edge tooltips must render as formatted HTML, not raw <b>/<br> tags.
                canvas = page.locator("#network canvas")
                box = canvas.bounding_box()
                tip_ok = None
                for y in (40, 60, 80, 100, 120, 140, 160, 200, 260, 340):
                    canvas.hover(position={"x": box["width"] / 2, "y": y})
                    page.wait_for_timeout(600)  # vis-network tooltipDelay is 300ms by default
                    if page.locator("div.vis-tooltip").count():
                        tip_ok = page.evaluate(
                            "() => { const t = document.querySelector('div.vis-tooltip');"
                            " return {bold: t.querySelectorAll('b').length, raw: t.textContent.includes('<b>')}; }"
                        )
                        break
                checker.check(tip_ok is not None and tip_ok["bold"] >= 1 and not tip_ok["raw"],
                              "Тултип узла графа — форматированный HTML, а не теги в тексте", str(tip_ok))
                # Wheel zoom in/out and node dragging.
                scale0 = page.evaluate("() => window.__impalaDebug.getScale()")
                canvas.hover(position={"x": box["width"] / 2, "y": box["height"] / 2})
                page.mouse.wheel(0, -240)
                page.wait_for_timeout(400)
                scale1 = page.evaluate("() => window.__impalaDebug.getScale()")
                checker.check(scale1 > scale0 * 1.05, "Колесо мыши приближает граф", f"{scale0} -> {scale1}")
                page.mouse.wheel(0, 480)
                page.wait_for_timeout(400)
                scale2 = page.evaluate("() => window.__impalaDebug.getScale()")
                checker.check(scale2 < scale1, "Колесо мыши отдаляет граф", f"{scale1} -> {scale2}")
                node_id = page.evaluate(
                    "() => JSON.parse(document.getElementById('profile-data').textContent).queries[0].nodes[0].id"
                )
                pos0 = page.evaluate("(id) => window.__impalaDebug.nodePosition(id)", node_id)
                dom = page.evaluate("(id) => window.__impalaDebug.nodeDom(id)", node_id)
                # canvasToDOM is relative to the canvas element; the mouse needs page coords.
                nx, ny = box["x"] + dom["x"], box["y"] + dom["y"]
                page.mouse.move(nx, ny)
                page.mouse.down()
                page.mouse.move(nx + 70, ny + 45, steps=8)
                page.mouse.up()
                page.wait_for_timeout(300)
                pos1 = page.evaluate("(id) => window.__impalaDebug.nodePosition(id)", node_id)
                moved = abs(pos1["x"] - pos0["x"]) + abs(pos1["y"] - pos0["y"])
                checker.check(moved > 20, "Узел графа перетаскивается нажатием и удержанием кнопки мыши", f"delta={moved}")
                page.mouse.move(10, 10)
                page.wait_for_timeout(200)
                shot("gantt-query-graph.png")
                graph_back.click()
                page.wait_for_url(lambda url: "/gantt/task/" in url, timeout=15000)
                page.wait_for_selector(".gantt-query-row", timeout=15000)
                checker.check(True, "Возврат с графа Impala к SQL-запросам задачи работает")

                back_href = page.locator(".gantt-back").get_attribute("href") or ""
                checker.check(back_href.startswith("/gantt/run/") and sql_link["dag_id"] in back_href and "run_id=" in back_href,
                              "Ссылка «К задачам запуска» ведёт на детальную страницу рана", back_href)
                page.locator(".gantt-back").click()
                page.wait_for_url(lambda url: "/gantt/run/" in url, timeout=15000)
                page.wait_for_selector(".gantt-task-row", timeout=15000)
                checker.check(True, "Возврат со страницы SQL-запросов к задачам запуска работает")
            else:
                checker.check(False, "В засянном дне есть ран gantt_demo_sql для проверки SQL-страницы")

            # Empty state: the Bash-only failing run has no GANTT_SQL markers.
            page.goto(f"{base_url}{failed_link['href']}", wait_until="networkidle")
            page.wait_for_selector(".gantt-task-row", timeout=15000)
            page.locator("a.gantt-task-label").first.click()
            page.wait_for_url(lambda url: "/gantt/task/" in url, timeout=15000)
            page.wait_for_load_state("networkidle")
            page.wait_for_selector(".gantt-empty", timeout=15000)
            empty_sql_title = page.locator(".gantt-empty h2").inner_text().strip()
            checker.check("нет SQL-маркеров" in empty_sql_title,
                          "Задача без SQL-маркеров показывает пустое состояние", empty_sql_title)
            checker.check(page.locator(".gantt-query-row").count() == 0, "На пустой SQL-странице нет строк запросов")

            missing_task = page.goto(f"{base_url}/gantt/task/", wait_until="domcontentloaded")
            checker.check(missing_task is not None and missing_task.status == 404,
                          "Страница SQL-запросов без параметров возвращает 404",
                          f"status={missing_task.status if missing_task else None}")
            missing_graph = page.goto(f"{base_url}/gantt/impala/?queryid=does-not-exist", wait_until="domcontentloaded")
            checker.check(missing_graph is not None and missing_graph.status == 404,
                          "Граф Impala для несуществующего queryid возвращает 404",
                          f"status={missing_graph.status if missing_graph else None}")

            # Landing page: queryid form + profile list; legacy /gantt/query/ redirects.
            landing = page.goto(f"{base_url}/gantt/impala/", wait_until="networkidle")
            checker.check(landing is not None and landing.status == 200,
                          "Страница /gantt/impala/ без параметров открывается (посадочная)",
                          f"status={landing.status if landing else None}")
            checker.check(page.locator("input#gantt-queryid-input").count() == 1,
                          "На посадочной странице есть форма ввода queryid")
            profile_ids = page.locator(".gantt-profile-id").all_inner_texts()
            checker.check(len(profile_ids) >= 2, "На посадочной странице перечислены профили из iquery", str(profile_ids))
            shot("gantt-impala-landing.png")
            legacy = page.goto(f"{base_url}/gantt/query/?queryid={quote(profile_ids[0], safe='')}", wait_until="networkidle")
            checker.check(legacy is not None and "/gantt/impala/" in legacy.url,
                          "Старый URL /gantt/query/ редиректит на /gantt/impala/", legacy.url if legacy else None)
            # Rebuild the graph for another queryid via the form on the graph page.
            page.fill("#gantt-queryid-input", profile_ids[1])
            page.click("button:has-text('Построить граф')")
            page.wait_for_url(lambda url: "/gantt/impala/" in url and quote(profile_ids[1], safe="") in url, timeout=15000)
            page.wait_for_selector("#network canvas", timeout=20000)
            rebuilt_id = page.locator("#queryId").inner_text().strip()
            checker.check(profile_ids[1] in rebuilt_id,
                          "Форма на странице графа перестраивает граф по другому queryid", rebuilt_id)

            # ------------------------------------- missing run / params -> 404
            missing = page.goto(f"{base_url}/gantt/run/?dag_id=no_such_dag&run_id=no_such_run&date={date_value}",
                                wait_until="domcontentloaded")
            checker.check(missing is not None and missing.status == 404,
                          "Несуществующий DAG-ран возвращает 404", f"status={missing.status if missing else None}")
            missing_params = page.goto(f"{base_url}/gantt/run/", wait_until="domcontentloaded")
            checker.check(missing_params is not None and missing_params.status == 404,
                          "Страница детализации без параметров dag_id/run_id возвращает 404", f"status={missing_params.status if missing_params else None}")

            # ---------------------------------------- date picker (empty day)
            page.goto(f"{base_url}/gantt/", wait_until="networkidle")
            page.wait_for_selector("#gantt-date-form", timeout=10000)
            page.fill("#gantt-date", args.empty_date)
            page.locator("#gantt-date-form button[type=submit]").click()
            page.wait_for_url(lambda url: f"date={args.empty_date}" in url, timeout=15000)
            page.wait_for_load_state("networkidle")
            page.wait_for_selector(".gantt-empty", timeout=10000)
            empty_title = page.locator(".gantt-empty h2").inner_text().strip()
            checker.check("За этот день запусков нет" in empty_title, "Для дня без запусков показано пустое состояние", empty_title)
            checker.check(page.locator("#gantt-date").input_value() == args.empty_date, "Date picker сохраняет выбранную дату", page.locator("#gantt-date").input_value())
            checker.check(page.locator(".gantt-run-row").count() == 0, "На пустой день нет строк DAG-ранов")
            checker.check(page.locator(".gantt-now-chip").count() == 0, "Для прошедшего дня маркер «сейчас» не показывается")
            checker.check(page.locator(".gantt-empty-actions a", has_text="Показать сегодня").count() == 1, "В пустом состоянии есть кнопка возврата к сегодня")
            checker.check(page.locator("h1.gantt-card-title").count() == 1 and page.locator(".gantt-alert").count() == 0, "Страница пустого дня без ошибок")
            checker.check(page.locator("#gantt-date-form #gantt-date").count() == 1 and page.locator(".gantt-card--main .gantt-zoom").count() == 0,
                          "На пустом дне выбор даты остаётся в шапке карточки, а масштаб скрыт")
            shot("gantt-empty-day.png")

            # Back to today via the "Показать сегодня" button.
            page.locator(".gantt-empty-actions a", has_text="Показать сегодня").click()
            page.wait_for_url(lambda url: urlparse(url).path == "/gantt/" and "date=" not in url, timeout=15000)
            page.wait_for_load_state("networkidle")
            page.wait_for_selector(".gantt-page", timeout=10000)
            back_date = page.locator("#gantt-date").input_value()
            if today:
                checker.check(back_date == today, "Кнопка «Показать сегодня» возвращает текущую дату", back_date)
            checker.check(page.locator(".gantt-run-row").count() == run_count, "После возврата к сегодняшнему дню снова показаны все раны", str(page.locator(".gantt-run-row").count()))

            # ------------------------------------- previous / next day arrows
            # (Bootstrap tooltips move the title attribute into data-original-title,
            # so the stable selector is aria-label.)
            page.locator(".gantt-icon-btn[aria-label='Предыдущий день']").click()
            page.wait_for_url(lambda url: "date=" in url, timeout=15000)
            page.wait_for_load_state("networkidle")
            prev_date = page.locator("#gantt-date").input_value()
            checker.check(prev_date != back_date and len(prev_date) == 10, "Стрелка «Предыдущий день» переключает дату", prev_date)
            # The previous day may itself contain runs (e.g. a seeded demo day).
            prev_empty = page.locator(".gantt-empty").count()
            prev_rows = page.locator(".gantt-run-row").count()
            checker.check((prev_empty == 1 and prev_rows == 0) or (prev_empty == 0 and prev_rows > 0),
                          "Предыдущий день открывается корректно (пустое состояние или лента ранов)",
                          f"empty={prev_empty}, rows={prev_rows}")

            # ---------------------------------------------- invalid date param
            page.goto(f"{base_url}/gantt/?date=2026-02-30", wait_until="networkidle")
            page.wait_for_selector(".gantt-alert", timeout=10000)
            alert_text = page.locator(".gantt-alert").inner_text()
            checker.check("не существует" in alert_text, "Для несуществующей даты показано понятное сообщение", alert_text)
            current_value = page.locator("#gantt-date").input_value()
            if today:
                checker.check(current_value == today, "При некорректной дате диаграмма строится за сегодня", current_value)
            checker.check(page.locator(".gantt-run-row").count() == run_count, "При некорректной дате данные за сегодня всё равно показаны")
            shot("gantt-invalid-date.png")

            # Any JS errors from our own code? (Ignore Airflow's known main.js bug
            # and the two deliberate 404 probes made above.)
            expected_404 = [e for e in console_errors if "status of 404" in e]
            own_console = [
                e for e in console_errors
                if not any(noise in e for noise in KNOWN_AIRFLOW_JS_NOISE) and "status of 404" not in e
            ]
            own_page_errors = [e for e in page_errors if not any(noise in e for noise in KNOWN_AIRFLOW_JS_NOISE)]
            checker.check(len(expected_404) == 4, "Четыре намеренных запроса несуществующих страниц вернули 404 (сетевые ошибки ожидаемы)", str(len(expected_404)))
            checker.noise = [e for e in console_errors + page_errors if any(noise in e for noise in KNOWN_AIRFLOW_JS_NOISE)]
            checker.check(not own_console, "Нет ошибок в консоли браузера (кроме известной ошибки Airflow main.js)", "; ".join(own_console)[:300])
            checker.check(not own_page_errors, "Нет необработанных исключений JS", "; ".join(own_page_errors)[:300])

            summary["console_noise_ignored"] = len(checker.noise)
        except Exception as exc:  # noqa: BLE001 - report any failure as a failed check
            checker.check(False, "Сценарий проверки завершился без исключений", f"{type(exc).__name__}: {exc}")
            try:
                shot("failure.png")
            except Exception:
                pass
        finally:
            context.close()
            browser.close()

    code = checker.report()
    summary["passed"] = len(checker.passed)
    summary["failed"] = len(checker.failed)
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
