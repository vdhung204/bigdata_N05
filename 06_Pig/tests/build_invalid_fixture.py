#!/usr/bin/env python3
"""Create a tiny synthetic CSV solely to exercise validation and reject paths."""
import csv
import sys

source, output = sys.argv[1:3]
with open(source, newline="", encoding="utf-8") as fh:
    rows = list(csv.reader(fh))[:4]
assert len(rows) == 4 and all(len(row) == 24 for row in rows)
rows[1][9] = "2020-02-29"  # Leap day and coordinate boundaries are valid.
rows[1][5] = "90"
rows[1][6] = "-180"
rows[2][13] = "not-a-number"
rows[2][9] = "2020-02-30"
rows[3][0] = ""
rows[3][5] = "90.1"
rows[3][6] = "-180.1"
rows[3][9] = "2019-02-29"
rows[3][10] = "25:00"
rows[3].append("extra")
century_bad = rows[1].copy()
century_bad[9] = "1900-02-29"
century_good = rows[1].copy()
century_good[9] = "2000-02-29"
rows.extend([century_bad, century_good])
with open(output, "w", newline="", encoding="utf-8") as fh:
    csv.writer(fh).writerows(rows)
