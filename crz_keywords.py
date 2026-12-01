# Marian Tihanyi | IDRP | 2026                                         |
# -------------------------------------------------------------------- |
# Shared keyword loading and matching for 04_tag_text_contracts.py     |
# and 07_keyword_tag_filter_tables.py. Keep this file next to them.    |
# -------------------------------------------------------------------- |
# keywords.txt format (unchanged): one category per line, the category |
# name first, keywords separated by commas.                            |
#                                                                      |
#   notebook   substring match (default) - a stem also matches its     |
#              inflected forms: "notebookov", "notebookmi"...          |
#   =myš       whole-word match - only "myš" as a separate word, not   |
#              "zmysle" or "úmyselne". Use it for short or ambiguous   |
#              terms: =TP, =HP, =RAM, =disk, =core, =i5...             |
#   pevný disk phrases work in both modes (whitespace is normalised).  |
#                                                                      |
# Text and keywords are compared in a normalised form: casefold,       |
# diacritics removed, words hyphenated across a line break rejoined,   |
# whitespace collapsed. So "tlačiareň" also matches OCR's "tlaciaren". |
# A word in a different case or without diacritics is the SAME keyword |
# here - do not list both variants ("sieť" + "siet"), it would be       |
# counted twice. Duplicates are reported when the file is loaded.      |
# -------------------------------------------------------------------- |

import re
import unicodedata
from collections import defaultdict


def normalise(text):
    text = text.casefold()
    text = re.sub(r'(\w)-[ \t]*\r?\n\s*(\w)', r'\1\2', text)
    text = unicodedata.normalize('NFKD', text)
    text = ''.join(ch for ch in text if not unicodedata.combining(ch))
    return re.sub(r'\s+', ' ', text)


class Keyword:
    def __init__(self, raw):
        raw = raw.strip()
        self.label = raw.casefold()           # column name in the output CSVs
        self.whole_word = raw.startswith('=')
        self.term = normalise(raw[1:] if self.whole_word else raw).strip()
        self.pattern = re.compile(r'(?<![0-9a-z])' + re.escape(self.term) + r'(?![0-9a-z])') \
            if self.whole_word else None

    def count(self, normalised_text):
        if self.pattern is not None:
            return len(self.pattern.findall(normalised_text))
        return normalised_text.count(self.term)


def load_categories(path='keywords.txt', verbose=True):
    # Returns a list of (category name, [Keyword, ...]).
    categories = []

    with open(path, 'r', encoding='utf-8') as fo:
        for line in fo:
            if not line.strip():
                continue

            parts = line.rstrip('\n').split(',')
            keywords = [Keyword(item) for item in parts[1:] if item.strip() and item.strip() != '=']
            categories.append((parts[0].strip(), keywords))

    if verbose:
        seen = defaultdict(list)
        for name, keywords in categories:
            for kw in keywords:
                seen[(kw.term, kw.whole_word)].append(f"{name}: {kw.label}")

        duplicates = [v for v in seen.values() if len(v) > 1]
        if duplicates:
            print(f"WARNING - {len(duplicates)} keyword(s) are identical after normalisation and will be counted twice:")
            for dup in duplicates:
                print('   ', ' | '.join(dup))

    return categories
