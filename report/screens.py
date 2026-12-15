import asyncio
import html
import re
from pathlib import Path

from playwright.async_api import async_playwright

HERE = Path(__file__).parent
LOGS = HERE.parent / "logs"
IMG = HERE / "img"
MARK = [r"сохранённая позиция группы: offset 75", r"первое прочитанное сообщение: offset 75[^\n]*", r"has no active members\.",
        r"ИТОГ: [^\n]*", r"дублей 0, потерянных 0, лишних 0", r"Created topic \w+\.", r"готово: доставлено 150[^\n]*",
        r"решение для сервиса[^\n]*", r"\bSIGKILL\b", r"retention\.ms=-1"]

def read(p):
    return (LOGS / p).read_text(encoding="utf-8")


def between(text, start, end=None):
    i = text.index(start)
    j = text.index(end, i + len(start)) if end else len(text)
    return text[i:j].rstrip()


def cut(text, width=600):
    return "\n".join(l if len(l) <= width else l[:width - 3] + "..." for l in text.splitlines())


def render(text):
    out = html.escape(text)
    for m in MARK:
        out = re.sub(m, lambda x: f"<b>{x.group(0)}</b>", out, flags=re.M)
    out = re.sub(r"^(### .*)$", r"<span class=cmd>\1</span>", out, flags=re.M)
    out = re.sub(r"^(\$ .*)$", r"<span class=cmd>\1</span>", out, flags=re.M)
    return out


PAGE = """<!doctype html><html><head><meta charset=utf-8><style>
body{margin:0;background:#d9dce1;padding:18px;font-family:'DejaVu Sans Mono',monospace}
.win{width:1400px;border-radius:8px;overflow:hidden;box-shadow:0 6px 24px rgba(0,0,0,.25)}
.bar{background:#3b3f46;color:#cfd3da;font:13px 'DejaVu Sans',sans-serif;padding:7px 12px;display:flex;gap:7px;align-items:center}
.dot{width:12px;height:12px;border-radius:50%;display:inline-block}
pre{margin:0;background:#1e2127;color:#d7dae0;font-size:12px;line-height:1.42;padding:12px 14px;white-space:pre-wrap;word-break:break-all}
b{color:#7ee787;font-weight:bold} .cmd{color:#79c0ff}
</style></head><body><div class=win><div class=bar><span class=dot style="background:#ff5f57"></span>
<span class=dot style="background:#febc2e"></span><span class=dot style="background:#28c840"></span>
&nbsp;TITLE</div><pre>BODY</pre></div></body></html>"""

T = "vk-de-hw7-kafka-streaming-frontend"
lag = read("05_lag.txt")
lc = read("02_long_check.txt")
dec = read("04_decision.txt")
ver = read("06_verify.txt")
dec_lines = dec.splitlines()
SHOTS = {
    "s1_topics": (T + " - топики Kafka и схема сообщения ответа",
                  between(read("03_topics.txt"), "[", "$ cat schemas/vacancy") + "\n\n$ cat schemas/answer.schema.json\n"
                  + (HERE.parent / "schemas" / "answer.schema.json").read_text(encoding="utf-8")),
    "s2_long": (T + " - проверка на 20 самых длинных вакансиях (итог)", between(lc, "итог проверки")),
    "s3_stream": (T + " - отправитель и первые ответы сервиса модели",
                  read("04_producer.txt").split("Container")[0].strip() + "\n\n$ docker logs hw7-decision\n" + "\n".join(dec_lines[:9])),
    "s4_failover": (T + " - тест остановки сервиса модели", read("05_failover.txt").strip()),
    "s5_lag": (T + " - kafka-consumer-groups.sh: начало, остановка, конец",
               between(lag, "===== 02:28:51", "===== 02:29:46") + "\n\n" + between(lag, "===== 03:50:47", "===== 03:51:25")
               + "\n\n" + between(lag, "===== 05:01:43 (итог)")),
    "s6_verify": (T + " - проверка таблицы Iceberg", between(ver, "[", "\nгрейд по модели")),
}

async def main():
    IMG.mkdir(exist_ok=True)
    async with async_playwright() as p:
        browser = await p.chromium.launch()
        page = await browser.new_page(viewport={"width": 1440, "height": 400}, device_scale_factor=1.5)
        for name, (title, text) in SHOTS.items():
            await page.set_content(PAGE.replace("TITLE", html.escape(title)).replace("BODY", render(cut(text))))
            await page.locator(".win").screenshot(path=str(IMG / f"{name}.png"))
            print(name)
        await browser.close()


asyncio.run(main())
