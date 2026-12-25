#!/usr/bin/env python3.12
"""Look at the status page in a real browser engine (Chromium, through Qt).

Runs kvd under a changing load, opens the page at desktop and phone widths, in
light and dark, checks it and saves pictures. Needs the package
python3-pyqt6.qtwebengine. Usage: tests/page.py OUTPUT_DIRECTORY
"""
import json
import os
import socket
import subprocess
import sys
import tempfile
import time

os.environ["QT_QPA_PLATFORM"] = "offscreen"
os.environ["QT_SCALE_FACTOR"] = "2"
if os.geteuid() == 0:  # the engine's sandbox does not work as root; the only page opened is our own
    os.environ["QTWEBENGINE_DISABLE_SANDBOX"] = "1"
from PyQt6.QtCore import QEventLoop, QPointF, QSize, Qt, QTimer, QUrl  # noqa: E402
from PyQt6.QtGui import QMouseEvent  # noqa: E402
from PyQt6.QtWebEngineCore import QWebEnginePage, QWebEngineProfile, QWebEngineSettings, qWebEngineChromiumVersion  # noqa: E402
from PyQt6.QtWebEngineWidgets import QWebEngineView  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
problems = []
stopped = []


def check(ok, text):
    print(("ok    " if ok else "WRONG ") + text, flush=True)
    if not ok:
        problems.append(text)


class Page(QWebEnginePage):
    def javaScriptConsoleMessage(self, level, message, line, source):
        if stopped and "fetch" in message:
            return  # expected: the page notices that the server is gone
        problems.append(f"console: {message} (line {line})")
        print("WRONG console:", message)


def pause(seconds):
    loop = QEventLoop()
    QTimer.singleShot(int(seconds * 1000), loop.quit)
    loop.exec()


def ask(page, script):
    loop, got = QEventLoop(), []
    page.runJavaScript(f"JSON.stringify({script})", lambda v: (got.append(v), loop.quit()))
    QTimer.singleShot(10000, loop.quit)
    loop.exec()
    return json.loads(got[0]) if got and got[0] else None


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def main():
    out = sys.argv[1]
    os.makedirs(out, exist_ok=True)
    app = QApplication(sys.argv[:1])
    port, web = free_port(), free_port()
    with tempfile.TemporaryDirectory() as tmp:
        for name in ("kvd", "kvbench"):
            subprocess.run(["go", "build", "-o", f"{tmp}/{name}", f"./cmd/{name}"], cwd=root, check=True)
        started = []
        kvd = subprocess.Popen([f"{tmp}/kvd", "-dir", f"{tmp}/db", "-addr", f"127.0.0.1:{port}", "-http",
                                f"127.0.0.1:{web}", "-memtable", "2MiB", "-level", "8MiB", "-table", "1MiB"],
                               stderr=subprocess.PIPE, text=True)
        started.append(kvd)
        try:
            while "status page" not in (line := kvd.stderr.readline()):
                if not line:
                    sys.exit("kvd did not start")
            views = {}
            for name, size, dark in (("desktop-light", (1280, 900), False), ("desktop-dark", (1280, 900), True),
                                     ("phone-light", (390, 844), False), ("phone-dark", (390, 844), True),
                                     ("small-phone", (320, 640), False)):
                view = QWebEngineView()
                page = Page(QWebEngineProfile(view), view)
                view.setPage(page)
                page.settings().setAttribute(QWebEngineSettings.WebAttribute.ShowScrollBars, False)
                view.resize(QSize(*size))
                view.load(QUrl(f"http://127.0.0.1:{web}/"))
                view.show()
                views[name] = view, dark
            for clients, op, seconds in ((5, "set", 6), (40, "mixed", 7), (0, "", 4), (20, "set", 7), (50, "mixed", 60)):
                if clients:
                    p = subprocess.Popen([f"{tmp}/kvbench", "-addr", f"127.0.0.1:{port}", "-op", op, "-clients",
                                          str(clients), "-keys", "200000", "-value", "200", "-warm", "0s", "-time",
                                          f"{seconds}s"], stdout=subprocess.DEVNULL)
                    started.append(p)
                    if seconds < 60:
                        while p.poll() is None:
                            pause(0.2)
                else:
                    pause(seconds)
            pause(8)
            for name, (view, dark) in views.items():
                page = view.page()
                if dark:
                    # The engine follows the desktop's colour scheme and offers no switch here,
                    # so apply the page's own dark rules directly.
                    ask(page, "(() => { for (const r of document.styleSheets[0].cssRules) if (r.conditionText && "
                              "r.conditionText.includes('dark')) for (const p of r.cssRules[0].style) "
                              "document.documentElement.style.setProperty(p, r.cssRules[0].style.getPropertyValue(p)); return 1 })()")
                got = ask(page, "{w: innerWidth, doc: document.documentElement.scrollWidth, h: document.documentElement.scrollHeight, "
                                "state: document.getElementById('state').textContent, lines: document.querySelectorAll('polyline').length, "
                                "rate: document.querySelector('.tile b').textContent, rows: document.querySelectorAll('#levels tr').length, "
                                "cut: [...document.querySelectorAll('h1,h2,b,td,th,dt,dd,summary')].filter(e => e.scrollWidth > e.clientWidth + 1 "
                                "&& e.clientWidth).map(e => e.textContent)}")
                check(got["doc"] <= got["w"], f"{name}: nothing wider than the window ({got['doc']} of {got['w']})")
                check(got["state"] == "✓ Running" and got["lines"] == 2 and got["rows"] > 1, f"{name}: figures shown, {got['rate']} commands/s")
                check(not got["cut"], f"{name}: no text cut off {got['cut'] or ''}")
                view.resize(view.width(), min(got["h"], 2400))
                pause(1.5)
                view.grab().save(f"{out}/{name}.png")

            # The tooltip and the table, as a user would open them.
            view = views["desktop-light"][0]
            box = ask(view.page(), "(r => [r.x + r.width * 0.6, r.y + 60])(document.querySelector('svg').getBoundingClientRect())")
            at = QPointF(*box)
            target = view.focusProxy()
            app.sendEvent(target, QMouseEvent(QMouseEvent.Type.MouseMove, at, target.mapToGlobal(at), Qt.MouseButton.NoButton,
                                              Qt.MouseButton.NoButton, Qt.KeyboardModifier.NoModifier))
            pause(1.3)
            tip = ask(view.page(), "(t => t.hidden ? '' : t.textContent)(document.querySelector('.tip'))")
            check(tip.endswith("ago"), f"moving the mouse over a chart shows: {tip!r}")
            view.grab().save(f"{out}/desktop-tooltip.png")
            ask(view.page(), "(document.querySelector('details').open = true)")
            pause(1.3)
            check(ask(view.page(), "document.querySelectorAll('details tbody tr').length") > 20, "the chart's table has rows")

            for p in started[1:]:
                p.kill()
                p.wait()
            stopped.append(kvd)
            kvd.terminate()
            kvd.wait()
            pause(3)
            text = ask(view.page(), "document.getElementById('state').textContent")
            check("No answer" in text, f"when the server is gone the page says: {text!r}")
        finally:
            for p in started:
                if p.poll() is None:
                    p.kill()
                    p.wait()
    print("engine: Chromium", qWebEngineChromiumVersion())
    sys.stdout.flush()
    os._exit(1 if problems else 0)


main()
