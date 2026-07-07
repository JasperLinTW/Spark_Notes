"""validate_notebooks.py — 逐一執行 notebook,回報「非練習、非選用」的真實錯誤。

用法:
    JAVA_HOME=/opt/homebrew/opt/openjdk@17 .venv/bin/python build_notebooks/validate_notebooks.py [nb1 nb2 ...]

策略:
- 用 nbclient 以 allow_errors=True 執行每份 notebook(遇錯不中斷,一次看完所有問題)。
- 對每個「有 error 輸出」的 cell,判斷是否為:
    (a) 練習起始碼(metadata.tags 含 'exercise')→ 預期會錯,略過。
    (b) 明確標記為需外部服務/套件/版本([不需執行]/[需...]/pip install/spark-submit/docker/kafka 等)→ 視為可接受,略過但列出。
    (c) 其他 → 判定為「真實錯誤」,需修正。
- 串流/需外部套件的 notebook 允許較多 (b) 類錯誤。
"""
import sys, os, re, glob
import nbformat
from nbclient import NotebookClient
from nbclient.exceptions import CellExecutionError

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NBDIR = os.path.join(ROOT, "notebooks")

OPTIONAL_MARKERS = [
    "[不需執行]", "不需執行", "[需", "需安裝", "pip install", "spark-submit",
    "docker", "kafka", "start-connect-server", "start-history-server",
    "delta", "iceberg", ".remote(", "statestore", "minikube", "kubectl",
]

def is_exercise(cell):
    return "exercise" in cell.get("metadata", {}).get("tags", [])

def is_optional(cell):
    src = "".join(cell.get("source", "")) if isinstance(cell.get("source"), list) else cell.get("source", "")
    low = src.lower()
    return any(m.lower() in low for m in OPTIONAL_MARKERS)

def cell_errored(cell):
    for out in cell.get("outputs", []):
        if out.get("output_type") == "error":
            return out.get("ename", "?"), " ".join(out.get("evalue", "").splitlines()[:1])
    return None

def run_one(path, timeout=240):
    nb = nbformat.read(path, as_version=4)
    client = NotebookClient(nb, timeout=timeout, allow_errors=True,
                            kernel_name="python3", resources={"metadata": {"path": NBDIR}})
    try:
        client.execute()
    except Exception as e:
        return {"path": path, "fatal": f"{type(e).__name__}: {e}", "real": [], "optional": [], "exercise": 0}
    real, optional, ex = [], [], 0
    for i, cell in enumerate(nb.cells):
        if cell.cell_type != "code":
            continue
        err = cell_errored(cell)
        if not err:
            continue
        if is_exercise(cell):
            ex += 1
        elif is_optional(cell):
            optional.append((i, err))
        else:
            real.append((i, err, "".join(cell.source)[:100]))
    return {"path": path, "fatal": None, "real": real, "optional": optional, "exercise": ex}

def main():
    targets = sys.argv[1:]
    if targets:
        paths = [os.path.join(NBDIR, t if t.endswith(".ipynb") else t + ".ipynb") for t in targets]
    else:
        paths = sorted(glob.glob(os.path.join(NBDIR, "*.ipynb")))
    total_real = 0
    for p in paths:
        name = os.path.basename(p)
        r = run_one(p)
        if r["fatal"]:
            print(f"❌ {name}: FATAL {r['fatal']}")
            total_real += 1
            continue
        tag = "✅" if not r["real"] else "⚠️ "
        print(f"{tag} {name}: real_errors={len(r['real'])} optional_skipped={len(r['optional'])} exercise_cells={r['exercise']}")
        for i, err, src in r["real"]:
            print(f"     └─ cell#{i} {err[0]}: {err[1]}")
            print(f"        src: {src!r}")
        total_real += len(r["real"])
    print(f"\n=== 總計真實錯誤:{total_real} ===")
    sys.exit(1 if total_real else 0)

if __name__ == "__main__":
    main()
