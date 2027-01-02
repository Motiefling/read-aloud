"""How the chapter numbers that are shown compare with a real library (DESIGN_LOG D55). Reads the database, changes nothing:
python scripts/check_numbers.py <database>"""

import sqlite3
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from readaloud.core.numbering import numbering, said  # noqa: E402

con = sqlite3.connect(f"file:{Path(sys.argv[1]).as_posix()}?mode=ro", uri=True)
books = defaultdict(list)
for work, number, title in con.execute("SELECT work_id, number, title FROM sections WHERE removed_at IS NULL AND number IS NOT NULL ORDER BY work_id, ordinal"):
    books[work].append((number, title))
began = time.perf_counter()
done = {work: numbering(chapters) for work, chapters in books.items()}
print(f"{len(books)} books, {sum(map(len, books.values()))} chapters, {time.perf_counter() - began:.2f} s")
before, after = Counter(), Counter()
for work, chapters in books.items():
    off, unnumbered, different = Counter(), 0, []
    for place, (number, title) in enumerate(chapters):
        n, x = said(title), done[work].shown(number)
        unnumbered += not x.own
        if n is not None:
            before["same" if n == number else "1 to 20" if abs(n - number) <= 20 else "more"] += 1
            d = x.number - n if x.own else None
            after["none" if d is None else "same" if d == 0 else "1 to 20" if abs(d) <= 20 else "more"] += 1
            off[d] += 1
            if d != 0 and (not different or different[-1][1] != d):
                different.append((place, d))
    down = [(p, a.number, b.number) for p, (a, b) in enumerate(zip(list(done[work].by_number.values()), list(done[work].by_number.values())[1:])) if b.number < a.number]
    far = [(p, a.number, b.number) for p, (a, b) in enumerate(zip(list(done[work].by_number.values()), list(done[work].by_number.values())[1:])) if b.number > a.number + 3]
    if different or down or far or unnumbered > 5 or abs(done[work].last - len(chapters)) > 20:
        print(work[:6], len(chapters), "last", done[work].last, "| unnumbered", unnumbered, "| shown - title", off.most_common(4), "| from", different[:5],
              "| steps back", len(down), down[:4], "| gaps", len(far), far[:4])
print("stored number against title:", dict(before))
print("shown number against title: ", dict(after))
