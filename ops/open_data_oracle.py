"""Lakeleto's reading of real open data, checked against pandas and scipy.

Downloads popular datasets from the UCI Machine Learning Repository (into a cache directory, once)
and reads each the way a user would: the ZIP as downloaded, the table inside it by its path. For
every file, lakeleto's SQL answers the row count, each column's non-null count and each numeric
column's sum; pandas (or scipy, for ARFF) reads the same bytes with options chosen by hand for that
file; the two must agree. The grid's read (`lakeleto head`) must count the same rows too, from the
table inside the archive and from the table extracted to a file, as a user who unzips it opens it.

    pip install -r ops/open_data_requirements.txt
    python ops/open_data_oracle.py target/release/lakeleto ~/.cache/lakeleto-uci

Needs a lakeleto built with `zip`, `excel` and `sql`. The datasets are the UCI repository's, under
CC BY 4.0; nothing here is committed.
"""
import hashlib
import io
import json
import math
import os
import subprocess
import sys
import tempfile
import urllib.request
import zipfile

import pandas as pd
from scipy.io import arff

LAKELETO = sys.argv[1]
UCI = sys.argv[2]

# (UCI id, the name its download is published under, the file it is saved as, its SHA-256 as
# these results were taken from: a download that differs is refused, not compared)
DOWNLOADS = [
    (327, "phishing+websites", "phishing/phishing.zip",
     "514f582cb44cba17251baf1d59f64cddff16efa2b644d091ce8d2a1e8d492940"),
    (53, "iris", "53.zip",
     "d11fe30213d36434a0879aab7cb00ce3c812eb7ba2495874438abff7b7b762e9"),
    (1, "abalone", "1.zip",
     "755a6a67c5b266961a3f149ea13be2cfb6e6c727e48cee3c83bc0b4526210ee4"),
    (2, "adult", "2.zip",
     "7537312dd56c2b98035880805ce99e68183a30ee468aa5329d6df0fbb3cc21bb"),
    (17, "breast+cancer+wisconsin+diagnostic", "17.zip",
     "bc154869ef13f753f9e2b5a17e248cfe1ba4b6721db7c4da9f4880e40b05d3af"),
    (19, "car+evaluation", "19.zip",
     "1559d51dcf327f4f8c71b711ceed7fd95a382fc8d8e1998667f4f23b82860403"),
    (45, "heart+disease", "45.zip",
     "b17cd273da9ce1caa4710fce80227ea454d4dbf9fcbc8e6a9121672751563adc"),
    (73, "mushroom", "73.zip",
     "face32f32647e0d939f6233f36dd30dd5d619ae9f3f9b8e10bea4ac7e1f60b1a"),
    (94, "spambase", "94.zip",
     "813ac1df8effac70463c09c9c4b11e8803eefcab54771af66150852bcdcd1636"),
    (186, "wine+quality", "186.zip",
     "3ed56667f4b828242bd732d7d1dd7f2861e54432239d7fa63877014cbb0304d4"),
    (222, "bank+marketing", "222.zip",
     "e0bf5f5de5b846e2f18e9d90606637267d46dfa260e0f17bb12e605db5efbeb4"),
    (236, "seeds", "236.zip",
     "5033bd71b24592fa70d9b3cc5be02332dc6d03d0b27e6655e6d553f39afab323"),
    (9, "auto+mpg", "9.zip",
     "5fc1507522b73b8050d3aa45df51eefe1b666ae5f428a5f1347b6483339f1003"),
    (235, "individual+household+electric+power+consumption", "235.zip",
     "9f84b46ade8a2d8e1286ec4b2b6c2987a45a755c59f263be3b3b3d10dfbda3ff"),
    (320, "student+performance", "320.zip",
     "82ae9d66437b9808df42e8c89d2bb179c46e9cfbcf06f38abc1d20b3b747e177"),
    (360, "air+quality", "360.zip",
     "d4a64013fb385288a8a48d9d193ca7079b2e1bbddf6f8d458feb8c08ab2b8a2a"),
    (544, "estimation+of+obesity+levels+based+on+eating+habits+and+physical+condition", "544.zip",
     "9cf2ee5e3c3139815c059217a832ff3c0a4ec07bc55b80245f1b94bb3254b297"),
    (545, "rice+cammeo+and+osmancik", "545.zip",
     "fe94e42046b829de21b92b0ffb6a22774fde021328cae799faa802a14e8dbed9"),
    (602, "dry+bean+dataset", "602.zip",
     "0a64eff5be87f48c3dbbfc0a12a56c5d5b5167ef8e61cd45d69b3e7c7130c06f"),
    (165, "concrete+compressive+strength", "165.zip",
     "dad85d14de8aee4e07479daa774e6b569a313715b71a3b92c95a07cf91c2c9a7"),
    (350, "default+of+credit+card+clients", "350.zip",
     "56c885f84457f6680f8438f02bfcdac9579323d8a94465ee5f26e32baa727602"),
    (242, "energy+efficiency", "242.zip",
     "499441eee27929a4b00417f58fd8c63c9cc14b8a71520cd0dd27fcb626738351"),
]


def download():
    for uci_id, slug, saved, sha256 in DOWNLOADS:
        path = os.path.join(UCI, saved)
        if not (os.path.exists(path) and os.path.getsize(path) > 0):
            os.makedirs(os.path.dirname(path), exist_ok=True)
            url = f"https://archive.ics.uci.edu/static/public/{uci_id}/{slug}.zip"
            with urllib.request.urlopen(url, timeout=300) as r, open(path, "wb") as f:
                f.write(r.read())
        with open(path, "rb") as f:
            got = hashlib.sha256(f.read()).hexdigest()
        if got != sha256:
            sys.exit(f"{path}: SHA-256 {got}, not the {sha256} this oracle was written against")


def member(zip_path, name):
    """The bytes of `name` in `zip_path`, through nested zips separated by `/`."""
    data = open(zip_path, "rb").read()
    parts = name.split("/")
    i = 0
    while i < len(parts):
        z = zipfile.ZipFile(io.BytesIO(data))
        # The longest prefix that is a member.
        for j in range(len(parts), i, -1):
            cand = "/".join(parts[i:j])
            if cand in z.namelist():
                data = z.read(cand)
                i = j
                break
        else:
            raise KeyError(name)
    return data


def run(args):
    out = subprocess.run([LAKELETO, *args], capture_output=True, text=True, timeout=600)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip())
    return out.stdout


def lakeleto_stats(path):
    schema = json.loads(run(["schema", path, "-o", "json"]))
    cols = schema["columns"]
    parts = ["count(*) AS n"]
    for i, c in enumerate(cols):
        q = '"' + c["name"].replace('"', '""') + '"'
        parts.append(f"count({q}) AS c{i}")
        if c["data_type"] in ("Int64", "Float64"):
            parts.append(f"sum(CAST({q} AS DOUBLE)) AS s{i}")
    sql = "SELECT " + ", ".join(parts) + " FROM t"
    row = json.loads(run(["query", sql, "--table", f"t={path}", "-o", "json"]))[0]
    return schema, cols, row


CASES = [
    # (archive, member, how pandas reads it)
    ("phishing/phishing.zip", "Training Dataset.arff", "arff"),
    ("53.zip", "iris.data", dict(header=None)),
    ("53.zip", "bezdekIris.data", dict(header=None)),
    ("1.zip", "abalone.data", dict(header=None)),
    ("2.zip", "adult.data", dict(header=None, skipinitialspace=True, na_values="?")),
    ("2.zip", "adult.test", dict(header=None, skiprows=1, skipinitialspace=True, na_values="?")),
    ("17.zip", "wdbc.data", dict(header=None)),
    ("19.zip", "car.data", dict(header=None)),
    ("45.zip", "processed.cleveland.data", dict(header=None, na_values="?")),
    ("73.zip", "agaricus-lepiota.data", dict(header=None, na_values="?")),
    ("94.zip", "spambase.data", dict(header=None)),
    ("186.zip", "winequality-red.csv", dict(sep=";")),
    ("186.zip", "winequality-white.csv", dict(sep=";")),
    ("222.zip", "bank.zip/bank-full.csv", dict(sep=";")),
    ("222.zip", "bank-additional.zip/bank-additional/bank-additional-full.csv", dict(sep=";")),
    ("236.zip", "seeds_dataset.txt", dict(sep=r"\s+", header=None)),
    ("9.zip", "auto-mpg.data", dict(sep=r"\s+", header=None, na_values="?")),
    ("235.zip", "household_power_consumption.txt", dict(sep=";", na_values="?", low_memory=False)),
    ("320.zip", "student.zip/student-mat.csv", dict(sep=";")),
    ("360.zip", "AirQualityUCI.csv", dict(sep=";", dtype=str)),
    ("544.zip", "ObesityDataSet_raw_and_data_sinthetic.csv", dict()),
    ("545.zip", "Rice_Cammeo_Osmancik.arff", "arff"),
    ("602.zip", "DryBeanDataset/Dry_Bean_Dataset.arff", "arff"),
    ("165.zip", "Concrete_Data.xls", ("excel", 0)),
    ("350.zip", "default of credit card clients.xls", ("excel", 1)),
    ("242.zip", "ENB2012_data.xlsx", ("excel", 0)),
    ("360.zip", "AirQualityUCI.xlsx", ("excel", 0)),
    ("602.zip", "DryBeanDataset/Dry_Bean_Dataset.xlsx", ("excel", 0)),
]


def oracle(archive, name, how):
    data = member(f"{UCI}/{archive}", name)
    if how == "arff":
        rows, _ = arff.loadarff(io.StringIO(data.decode("utf-8", "replace")))
        df = pd.DataFrame(rows)
        for c in df.columns:
            if df[c].dtype == object:
                df[c] = df[c].map(lambda v: v.decode() if isinstance(v, bytes) else v)
        return df
    if isinstance(how, tuple) and how[0] == "excel":
        # Not pandas' calamine engine: lakeleto reads workbooks with calamine, so it would check
        # itself.
        engine = "xlrd" if name.lower().endswith(".xls") else "openpyxl"
        df = pd.read_excel(io.BytesIO(data), header=how[1], engine=engine)
        return df.dropna(how="all").dropna(axis=1, how="all")
    df = pd.read_csv(io.BytesIO(data), **how)
    # Rows every field of which is empty are no rows (AirQuality's trailing `;;;;`).
    return df.dropna(how="all")


# Past this many rows, a table's grid read is not printed whole to count it.
GRID_MAX = 100_000


def grid_rows(archive, name, rows):
    """The rows lakeleto's grid reads of the table, extracted to a file and inside the archive:
    None for a table of more than GRID_MAX rows."""
    if rows > GRID_MAX:
        return None
    counts = []
    with tempfile.TemporaryDirectory() as tmp:
        extracted = os.path.join(tmp, os.path.basename(name))
        with open(extracted, "wb") as f:
            f.write(member(f"{UCI}/{archive}", name))
        for path in (extracted, f"{UCI}/{archive}/{name}"):
            out = run(["head", path, "-n", str(rows + 1), "-o", "ndjson"])
            counts.append(sum(1 for line in out.splitlines() if line.strip()))
    return counts


download()
failures = 0
for archive, name, how in CASES:
    path = f"{UCI}/{archive}/{name}"
    label = f"{archive}/{name}"
    try:
        schema, cols, got = lakeleto_stats(path)
        want = oracle(archive, name, how)
        grid = grid_rows(archive, name, len(want))
    except Exception as e:  # noqa: BLE001
        failures += 1
        print(f"FAIL {label}: {e}")
        continue
    problems = []
    if got["n"] != len(want):
        problems.append(f"rows {got['n']} vs {len(want)}")
    if len(cols) != len(want.columns):
        problems.append(f"columns {len(cols)} vs {len(want.columns)}")
    for i, c in enumerate(cols[: len(want.columns)]):
        w = want.iloc[:, i]
        if got.get(f"c{i}") != int(w.notna().sum()):
            problems.append(f"col {i} ({c['name']}) non-null {got.get(f'c{i}')} vs {int(w.notna().sum())}")
        if f"s{i}" in got and got[f"s{i}"] is not None:
            ws = pd.to_numeric(w, errors="coerce").sum()
            if not math.isclose(got[f"s{i}"], ws, rel_tol=1e-9, abs_tol=1e-6):
                problems.append(f"col {i} ({c['name']}) sum {got[f's{i}']} vs {ws}")
    for where, n in zip(("extracted", "in the archive"), grid or []):
        if n != len(want):
            problems.append(f"grid {where}: rows {n} vs {len(want)}")
    dialect = schema.get("read_as", "")
    head = f"{schema['format']}{', ' + dialect if dialect else ''}"
    if problems:
        failures += 1
        print(f"FAIL {label} [{head}]: " + "; ".join(problems[:6]))
    else:
        counted = "" if grid else ", grid not counted"
        print(f"ok   {label} [{head}] {got['n']} rows x {len(cols)} cols{counted}")
print(f"{len(CASES) - failures}/{len(CASES)} agree")
sys.exit(1 if failures else 0)
