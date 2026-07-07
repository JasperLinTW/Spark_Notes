"""nbhelper — 極簡 Jupyter Notebook 產生器(純標準函式庫,不依賴 nbformat)。

用途:讓每份教材以「產生器腳本」的方式撰寫,內容用 Python 三引號字串即可,
JSON 正確性由本模組保證。

用法範例:
    from nbhelper import NB
    nb = NB(title="範例")
    nb.md('''
# 標題
一段 **Markdown** 說明。
''')
    nb.code('''
from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()
''')
    nb.note("這裡是給你自己寫筆記的空白區塊")
    nb.save("../notebooks/99_example.ipynb")

設計重點:
- md() / code() 接受單一字串,前後多餘空行會被去除。
- note() 產生一個 Markdown「筆記區」,方便邊學邊記。
- exercise() 產生練習題區塊(Markdown 題目 + 空白 code cell)。
- source 以「每行含換行」的 list 儲存,符合 nbformat 慣例。
"""

import json
import os


def _src(text: str):
    """把字串轉成 nbformat 要求的 source 格式(list[str],每行結尾保留 \\n,最後一行不加)。"""
    text = text.strip("\n")
    lines = text.split("\n")
    return [l + "\n" for l in lines[:-1]] + [lines[-1]] if lines else [""]


class NB:
    def __init__(self, title: str = "", python_version: str = "3.10"):
        self.cells = []
        self.title = title
        self.python_version = python_version

    def md(self, text: str):
        self.cells.append({
            "cell_type": "markdown",
            "metadata": {},
            "source": _src(text),
        })
        return self

    def code(self, text: str, tags=None):
        meta = {}
        if tags:
            meta["tags"] = list(tags)
        self.cells.append({
            "cell_type": "code",
            "metadata": meta,
            "execution_count": None,
            "outputs": [],
            "source": _src(text),
        })
        return self

    def note(self, hint: str = ""):
        """給學習者的筆記區塊(可雙擊編輯)。"""
        body = "### 📝 我的筆記\n\n" + (f"> 提示:{hint}\n\n" if hint else "")
        body += "<!-- 在這裡寫下你的理解、疑問、實驗結果 -->\n\n\\\n\\\n\\"
        self.md(body)
        return self

    def exercise(self, prompt: str, starter: str = "# 在這裡作答\n"):
        """練習題:一個 Markdown 題目 + 一個可執行的空白 code cell。"""
        self.md("### 🧪 練習\n\n" + prompt)
        self.code(starter, tags=["exercise"])
        return self

    def divider(self, label: str):
        self.md(f"---\n\n## {label}\n---")
        return self

    def save(self, path: str):
        nb = {
            "cells": self.cells,
            "metadata": {
                "kernelspec": {
                    "display_name": "Python 3",
                    "language": "python",
                    "name": "python3",
                },
                "language_info": {
                    "name": "python",
                    "version": self.python_version,
                },
                "spark_notes_title": self.title,
            },
            "nbformat": 4,
            "nbformat_minor": 5,
        }
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(nb, f, ensure_ascii=False, indent=1)
        print(f"✅ wrote {path} ({len(self.cells)} cells)")
        return path
