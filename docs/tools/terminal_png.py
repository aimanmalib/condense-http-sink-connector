"""Renders docs/images/quickstart.png from REAL quickstart logs (nothing typed by hand).

1. Run the quickstart (examples/quickstart/docker-compose.yml) until the receiver has printed a few lines.
2. Save the logs into one folder:
     docker compose logs --no-log-prefix connector | grep -v '"logger":"kafkajs"' | head -4 > <dir>/conn.log
     docker compose logs --no-log-prefix receiver | sed -n '2,9p'                         > <dir>/recv.log
     curl -s localhost:9464/metrics | grep -E '^condense_http_sink_(up|records_delivered_total|requests_total)' > <dir>/metrics.log
3. uv run --with playwright==1.58.0 python docs/tools/terminal_png.py <dir> docs/images/quickstart.png
Then update the image's alt text in README.md if the numbers changed.
"""
import html
import pathlib
import sys

from playwright.sync_api import sync_playwright

src, out = pathlib.Path(sys.argv[1]), sys.argv[2]


def block(title, cmd, name):
    lines = html.escape((src / name).read_text().rstrip())
    return (f'<div class="pane"><div class="bar"><span></span><span></span><span></span><b>{title}</b></div>'
            f'<pre><i>$ {html.escape(cmd)}</i>\n{lines}</pre></div>')


page = f"""<html><head><style>
body{{margin:0;background:#ffffff;font-family:'DejaVu Sans Mono',monospace;padding:24px;width:1392px}}
.pane{{background:#16181d;border-radius:10px;margin-bottom:16px;overflow:hidden}}
.bar{{background:#23262d;padding:9px 12px;display:flex;gap:7px;align-items:center}}
.bar span{{width:11px;height:11px;border-radius:50%;background:#3a3e47}}
.bar b{{color:#9aa0aa;font-weight:400;font-size:13px;margin-left:8px;font-family:'DejaVu Sans',sans-serif}}
pre{{margin:0;padding:14px 16px;color:#e8e8e8;font-size:14px;line-height:1.5;white-space:pre-wrap}}
i{{color:#7fb3ff;font-style:normal}}
</style></head><body>
{block("connector", "docker compose logs connector", "conn.log")}
{block("receiver (checks every signature)", "docker compose logs receiver", "recv.log")}
{block("metrics", "curl -s localhost:9464/metrics | grep -E '^condense_http_sink_(up|records_delivered_total|requests_total)'", "metrics.log")}
</body></html>"""
tmp = src / "terminal.html"
tmp.write_text(page)
with sync_playwright() as p:
    browser = p.chromium.launch()
    tab = browser.new_page(viewport={"width": 1440, "height": 400}, device_scale_factor=1)
    tab.goto(tmp.resolve().as_uri())
    tab.screenshot(path=out, full_page=True)
    browser.close()
tmp.unlink()
print(out)
