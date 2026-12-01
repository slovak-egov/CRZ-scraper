# Matej Badin | UHP | 2019                                              |
# Marian Tihanyi | IDRP | 2021											|
# --------------------------------------------------------------------  |
# Packages needed :  numpy, os, pandas, camelot, time, sys	            |
#                    pdfminer.six -- requirement already met			|
#                    for Camelot										|
# --------------------------------------------------------------------  |
# Extract tables from already tagged and filtered relevant contracts    |
# --------------------------------------------------------------------  |
# 2026 changes                                                         |
#                                                                       |
# 1. camelot temp-file leak: camelot 1.0.x writes a single-page PDF and |
#    a page PNG into a new temp folder for every read_pdf() call and    |
#    deletes them only at program exit. On Debian /tmp is a RAM disk,   |
#    so a long run filled it. Every page now gets its own scratch       |
#    folder on disk (CAMELOT_TMP), deleted right after the page.        |
#                                                                       |
# 2. Memory explosion on drawing pages (contract 9447806, 5052332.pdf,  |
#    page 40 - an AutoCAD drawing): pdfminer's text-box grouping for    |
#    reading order compares every text box with every other one, so     |
#    memory grows quadratically (~100 MB/s, the machine ends in swap -  |
#    the run "hung" for hours). camelot does not need that grouping;    |
#    it is switched off (LAYOUT_KWARGS). Tested: identical tables on 59 |
#    normal pages, ~4x faster overall; page 40 takes 15 s / 0.7 GB.     |
#                                                                       |
# 3. Hard guarantee per page: each page runs in a forked child process  |
#    with a memory cap (PAGE_MEMORY_GB) and a time limit (PAGE_TIMEOUT).|
#    A page that overruns either is killed and skipped - unlike the     |
#    SIGALRM timeout, this works even when the stall is in compiled     |
#    code or the machine is swapping. Skipped pages are listed in       |
#    camelot_skipped_pages.txt.                                         |
#                                                                       |
# 4. Resumable: progress is saved into CRZ_DB_clean_text_tagged.csv at  |
#    least every SAVE_EVERY seconds; on restart, contracts already      |
#    finished (Pocet_stran > 0) are skipped instead of the script       |
#    refusing to run. A contract that is processed again first loses    |
#    its old table files, so no stale tables are left for 07.           |
#                                                                       |
# From Marian's 2026 man-day version: per-page timeout, flavor=lattice. |
# --------------------------------------------------------------------  |

import os
import numpy as np
import pandas as pd
import camelot  # $ python3.9 -m pip install camelot-py
# $ python3.9 -m pip install "camelot-py[cv]"
import time
import sys
import shutil
import tempfile
import resource
import multiprocessing
import camelot.utils

# pdfminer for extracting information about number of pages
from pdfminer.pdfparser import PDFParser
from pdfminer.pdfdocument import PDFDocument
from pdfminer.pdfpage import PDFPage
from pdfminer.pdfinterp import resolve1

# Destination:
working_dir = os.getcwd() + '/contracts_relevant/'

# Open tagged spreadsheet and read information, sorted
DB_clean_tagged = pd.read_csv('CRZ_DB_clean_text_tagged.csv', delimiter='|', dtype=str)

# Remove the "Unnamed: 0..." index columns left by earlier to_csv() calls.
# FIX 2026: the original called drop('Unnamed: 0') without axis=1, which never removed anything.
DB_clean_tagged = DB_clean_tagged.loc[:, ~DB_clean_tagged.columns.str.startswith('Unnamed:')]

number_of_contracts = len(DB_clean_tagged.index)

# ---------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------
CAMELOT_FLAVOR = 'lattice'
PAGE_TIMEOUT = 60          # seconds per page, then the page is skipped (drawing pages take ~15 s)
PAGE_MEMORY_GB = 4         # memory cap per page, then the page is skipped
SAVE_EVERY = 60            # seconds between progress saves
# boxes_flow=None switches off pdfminer's reading-order grouping of text boxes (quadratic in
# memory and time, not used by camelot) - see the header, point 2.
LAYOUT_KWARGS = {'boxes_flow': None}

# Scratch space on disk (not the /tmp RAM disk). Emptied on every start.
CAMELOT_TMP = os.path.join(os.getcwd(), 'camelot_tmp')
shutil.rmtree(CAMELOT_TMP, ignore_errors=True)
os.makedirs(CAMELOT_TMP, exist_ok=True)


def _enter_without_atexit(self):
    # camelot's own version also registers shutil.rmtree for program exit; that is pointless
    # here (the scratch folder is deleted after every page) and would print thousands of
    # FileNotFoundError tracebacks at the end of the run.
    self.name = tempfile.mkdtemp()
    return self.name


camelot.utils.TemporaryDirectory.__enter__ = _enter_without_atexit

_fork = multiprocessing.get_context('fork')


def _page_worker(conn, path, page, scratch):
    # Runs in a child process: memory cap, temp files into the page's scratch folder.
    try:
        limit = PAGE_MEMORY_GB * 2 ** 30
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))
        tempfile.tempdir = scratch
        tables = camelot.read_pdf(path, pages=str(page), flavor=CAMELOT_FLAVOR,
                                  suppress_stdout=True, layout_kwargs=LAYOUT_KWARGS)
        conn.send(('ok', [(t.df, t.parsing_report) for t in tables]))
    except MemoryError:
        conn.send(('memory', f'more than {PAGE_MEMORY_GB} GB'))
    except Exception as e:
        conn.send(('error', repr(e)))
    finally:
        conn.close()


def extract_page(path, page):
    # Returns (status, payload): ('ok', [(DataFrame, parsing_report), ...]) or
    # ('timeout' | 'memory' | 'error' | 'crashed', reason). Never hangs longer than PAGE_TIMEOUT.
    scratch = tempfile.mkdtemp(dir=CAMELOT_TMP)
    receiver, sender = _fork.Pipe(duplex=False)
    proc = _fork.Process(target=_page_worker, args=(sender, path, page, scratch), daemon=True)
    proc.start()
    sender.close()

    try:
        if receiver.poll(PAGE_TIMEOUT):
            try:
                return receiver.recv()
            except EOFError:      # the child died without an answer (killed by the system, crash)
                return 'crashed', f'exit code {proc.exitcode}'
        return 'timeout', f'more than {PAGE_TIMEOUT} s'
    finally:
        receiver.close()
        if proc.is_alive():
            proc.kill()
        proc.join(5)
        shutil.rmtree(scratch, ignore_errors=True)


def count_pages(path):
    # Number of pages of a PDF. FIX 2026: /Count may legally be an indirect object reference
    # (e.g. PDFs straight from Konica Minolta scanners, contract 10631288) - resolve it. If the
    # value is still not a sane number, count the pages by walking the page tree.
    with open(path, 'rb') as fh:
        document = PDFDocument(PDFParser(fh))
        count = resolve1(resolve1(document.catalog['Pages']).get('Count'))
        if isinstance(count, int) and count > 0:
            return count
        return sum(1 for _ in PDFPage.create_pages(document))


def write_table(df, path):
    # Same format as camelot's Table.to_csv(path, sep='|').
    df.to_csv(path, sep='|', encoding='utf-8', index=False, header=False, quoting=1)


def hms(seconds):
    hours, reminder = divmod(seconds, 3600)
    minutes, secs = divmod(reminder, 60)
    return f"{int(hours)}:{int(minutes):02d}:{int(secs):02d}"


# ---------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------
if 'Pocet_stran' in DB_clean_tagged.columns:
    done = pd.to_numeric(DB_clean_tagged['Pocet_stran'], errors='coerce').fillna(0) > 0
    print(f"Resuming: {int(done.sum())} of {number_of_contracts} contracts already processed, they are skipped.")
else:
    position = DB_clean_tagged.columns.get_loc('Prilohy_datum') + 1
    DB_clean_tagged.insert(position, 'Pocet_stran', '0')
    DB_clean_tagged.insert(position + 1, 'Pocet_tabuliek', '0')
    DB_clean_tagged.insert(position + 2, 'Tabulky_strany', '[]')
    done = pd.Series(False, index=DB_clean_tagged.index)

print('Counting and processing pages in PDFs...')

total_start_time = time.time()
last_save = time.time()
skipped_pages = []
contracts_len = len(str(number_of_contracts))

for n, (index, row) in enumerate(DB_clean_tagged.iterrows()):
    if done[index]:
        continue

    contract_dir = working_dir + str(row['ID']) + '/'
    target_dir = contract_dir + 'tables'

    if not os.path.isdir(contract_dir):
        print(f"ID: {row['ID']}: folder not found, skipping.")
        continue

    # Remove table files left by an earlier (interrupted) run of this contract, so a rerun that finds
    # fewer tables cannot leave stale higher-numbered files behind for 07:
    if os.path.isdir(target_dir):
        for old in os.listdir(target_dir):
            if old.startswith('table_') and old.endswith('.csv'):
                os.remove(os.path.join(target_dir, old))

    # 04 stores every document as PDF (Word files as "<name>.docx.pdf") next to its .txt:
    content = sorted(x for x in os.listdir(contract_dir)
                     if os.path.isfile(contract_dir + x) and x.casefold().endswith('.pdf'))

    # FIX 2026: table numbering and the list of table pages are per CONTRACT, not per file.
    # The original restarted at 1 for every attachment file, so 07 (which keys tables by
    # this number) silently dropped tables, and Tabulky_strany kept only the last file.
    pages = 0
    number_of_tables = 0
    tables_pages = []
    start_time = time.time()

    # Loop through all pdf attachments in contract's ID folder:
    for k, f in enumerate(content):
        print(f"ID: {row['ID']}, {str(n + 1).rjust(contracts_len)} of {number_of_contracts}, "
              f"file: {f}, {k + 1} of {len(content)}", end=" -> ")

        try:
            p = count_pages(contract_dir + f)
        except Exception as e:
            print(f"\n\tCannot read the PDF ({e!r}), skipping file.")
            continue

        pages += p
        print(f" Number of pages: {p}, starting process...")
        os.makedirs(target_dir, exist_ok=True)

        for page in range(1, p + 1):
            # Shown BEFORE the page is processed, so a slow page is visible as the current one:
            print(f"\r\tProcessing page: {page} of {p}, time elapsed: {hms(time.time() - start_time)}, "
                  f"total from the start: {hms(time.time() - total_start_time)}   ", end="", flush=True)

            status, payload = extract_page(contract_dir + f, page)

            if status != 'ok':
                print(f"\n\tPage {page}: {status} ({payload}), page skipped.")
                skipped_pages.append(f"{row['ID']}|{f}|{page}|{status}|{payload}")
                continue

            for df, report in payload:
                number_of_tables += 1
                table_name = 'table_' + f + '_' + str(number_of_tables) + '.csv'
                print(f"\n\tPage {page}: table found, report: {report}, output file: {table_name}")
                write_table(df, os.path.join(target_dir, table_name))
                tables_pages.append(page)

        print(f"\n\tProcessed {p} pages in {hms(time.time() - start_time)}")

    # Stored as text: on a resumed run these columns are read from the CSV as strings, and newer
    # pandas refuses to put an int into a string column.
    DB_clean_tagged.at[index, 'Pocet_stran'] = str(pages)
    DB_clean_tagged.at[index, 'Pocet_tabuliek'] = str(number_of_tables)
    DB_clean_tagged.at[index, 'Tabulky_strany'] = str(tables_pages)

    # Save progress regularly, so an interrupted run can be resumed:
    if time.time() - last_save > SAVE_EVERY:
        DB_clean_tagged.to_csv('CRZ_DB_clean_text_tagged.csv', sep='|')
        last_save = time.time()

# Save final result
DB_clean_tagged.to_csv('CRZ_DB_clean_text_tagged.csv', sep='|')
shutil.rmtree(CAMELOT_TMP, ignore_errors=True)

# Pages skipped (timeout, memory, error) - for manual review. Appended, so a resumed run keeps earlier entries:
new_file = not os.path.exists('camelot_skipped_pages.txt')
with open('camelot_skipped_pages.txt', 'a', encoding='utf-8') as fo:
    if new_file:
        fo.write('ID|file|page|reason|detail\n')
    fo.write(''.join(line + '\n' for line in skipped_pages))
print(f"Pages skipped: {len(skipped_pages)} (listed in camelot_skipped_pages.txt)")
