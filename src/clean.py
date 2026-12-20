import html
import re


def clean_text(t):
    if t is None:
        return None
    t = str(t)
    t = re.sub(r"<[^>]+>", " ", t.replace("<p>", "\n"))
    return re.sub(r"\s+", " ", html.unescape(t)).strip()
