# Matej Badin    | UHP  | 2019                                          |
# Marian Tihanyi | IDRP | 2021 (update, improvements, integration with  |
#                               OCR)                                    |
# Original name of the script: filter_text_contracts.py					|
# --------------------------------------------------------------------  |
# Packages needed :  re, os, ast, pandas, subprocess                    |
# --------------------------------------------------------------------  |
# OS packages needed:													|
# 1. tesseract															|
# 	 Debian flavour: # apt install tesseract-ocr-all					|
# 2. poppler-utils														|
# 	 Debian flavour: # apt install poppler-utils						|
# 3. calibre															|
#	 Uses ebook-convert for conversion of docx to pdf.					|
#    Debian flavour: # apt install calibre calibre-bin                  |
#                                                                       |
# 4. Conversion tools since Debian Trixie work insied liberoffice.      |
#    in Debian: # apt install libreoffice-script-provider-python        |
#    in Python code:                                                    |
#       replace 'unoconv ' + contract with:                             |
#       'libreoffice --convert-to pdf ' + contract                      |
#                                                                       |
# DEPRECATED since Debian Trixie:                                       |
# 4. unoconv, libreoffice												|
#    Used for conversion of binary ms word .doc format to pdf.			|
#    Debian flavour: # apt install unoconv <libreoffice_packages>	    |
# --------------------------------------------------------------------  |
# Parsing downloaded data from CRZ GOV obtained by download_dump script.|
# Extracting text from PDF files - either directly, if possible, or     |
# using tesseract OCR engine, if the text cannot be extracted directly  |
# (if the PDF is a scanned document).									|
# The script was updated by OCR, so the original OCR.py script became	|
# obsolete.																|
# User is given a choice at the very beginning, whether to:				|
# 1. Process only textual contracts (extractable PDFs) - fast			|
# 2. Process only scanned contracts (OCR) - very slow					|
# 3. Process both - very slow + "fast" textual processing (even slower)	|
# any other key: Quit.													|

# --------------------------------------------------------------------  |
# 2026 fixes:                                                           |
# - contract.rstrip(".docx") stripped a SET of characters, not the      |
#   suffix ("info.docx" -> "inf"); same for fname.strip('.txt').        |
#   File names are now built with os.path functions.                    |
# - libreoffice --convert-to wrote the PDF into the current directory   |
#   (no --outdir), so the next step looked for it in the wrong place.   |
# - A single output.txt in the current directory was shared by all      |
#   files: when pdftotext failed, the previous file's text was used     |
#   (or the script crashed). Each file now gets its own temporary file. |
# - Converted Word documents were saved as PDF content under the        |
#   original .docx/.doc name. They are now saved as "<name>.docx.pdf"   |
#   with the text in "<name>.docx.pdf.txt".                             |
# - Shell commands are run with argument lists (no quoting problems     |
#   with spaces or special characters in file names).                   |
# - The starting-number prompt looped forever on an out-of-range value. |
# - Duplicate checks use a set instead of a list (O(1) lookups).        |
# --------------------------------------------------------------------  |

import os
import re
import ast
import shutil
import tempfile
import subprocess
import pandas as pd

# There are duplicates of the same contracts uploaded to the CRZ database.
# That's why a control DB is implemented to prevent duplicate processing
# of the same contracts:
control_db = set()
process_level = 0


# Sorting function for processed files:
def natural_sort(l_text):
    convert = lambda text: int(text) if text.isdigit() else text.lower()
    alphanum_key = lambda key: [convert(c) for c in re.split('([0-9]+)', key)]
    return sorted(l_text, key=alphanum_key)


def run(cmd):
    # Runs an external tool quietly, returns its exit code (127 if the tool is missing).
    try:
        return subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode
    except FileNotFoundError:
        print(f"\t - ERROR: '{cmd[0]}' is not installed.")
        return 127


def convert_word_to_pdf(src, kind):
    # Converts .docx / .doc to "<original name>.pdf" next to the source. Returns the PDF path or None.
    out_pdf = src + '.pdf'

    if os.path.exists(out_pdf):
        os.remove(out_pdf)

    if kind == 'docx':
        run(['ebook-convert', src, out_pdf])

    if not os.path.exists(out_pdf):
        # libreoffice names the output "<stem>.pdf" inside --outdir, so convert in a temp dir and rename.
        # Since Debian 13 Trixie, unoconv is no longer supported, but thanks to the package
        # libreoffice-script-provider-python, conversion is possible directly using libreoffice.
        tmp = tempfile.mkdtemp(prefix='crz_lo_')
        run(['libreoffice', '--headless', '--convert-to', 'pdf', '--outdir', tmp, src])
        produced = os.path.join(tmp, os.path.splitext(os.path.basename(src))[0] + '.pdf')

        if os.path.exists(produced):
            shutil.move(produced, out_pdf)

        shutil.rmtree(tmp, ignore_errors=True)

    return out_pdf if os.path.exists(out_pdf) else None


def extract_text(pdf):
    # Direct text extraction (poppler-utils). Returns the text, or None if pdftotext failed.
    fd, tmp_txt = tempfile.mkstemp(prefix='crz_', suffix='.txt')
    os.close(fd)

    try:
        if run(['pdftotext', '-q', pdf, tmp_txt]) != 0:
            return None

        with open(tmp_txt, 'r', encoding='utf-8', errors='replace') as fo:
            return fo.read()
    finally:
        if os.path.exists(tmp_txt):
            os.remove(tmp_txt)


def ocr_pdf(pdf):
    # Renders pages to PNG (pdftoppm) and OCRs them with tesseract. Returns the text.
    tmp = tempfile.mkdtemp(prefix='crz_ocr_')

    try:
        print("\t\t 1. Creating PNG images from particular pages, please wait...")
        run(['pdftoppm', '-q', '-png', '-r', '350', '-gray', pdf, os.path.join(tmp, 'page')])
        print("\t\t    ...finished creating images.")

        pages = natural_sort([f for f in os.listdir(tmp) if f.endswith('.png')])

        print("\t\t 2. Performing OCR...")
        text = ''

        for p, page in enumerate(pages):
            print('\t\t    ...on page:', p + 1, 'of', len(pages))
            out_base = os.path.join(tmp, 'ocr_out')
            run(['tesseract', os.path.join(tmp, page), out_base, '-l', 'eng+ces+slk'])

            if os.path.exists(out_base + '.txt'):
                with open(out_base + '.txt', 'r', encoding='utf-8', errors='replace') as fo:
                    text += fo.read()
                os.remove(out_base + '.txt')

        return text
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if not os.path.exists('contracts_text'):
    os.makedirs('contracts_text')

# Source dir:
raw_dir = os.path.join(os.getcwd(), 'contracts')

# Destination dir:
text_dir = os.path.join(os.getcwd(), 'contracts_text')

DB_clean = pd.read_csv(os.path.join(os.getcwd(), 'CRZ_DB_clean.csv'), delimiter='|', dtype=str)
number_of_contracts = DB_clean.shape[0]

textual = 0
scanned = 0
failed = 0

# Explanation of the following options presented to the user.
#
# Originally, there were 2 scripts:
#
# 1. filter_text_contracts.py, which extracted text from contracts directly
# if possible ("textual" contracts), while putting those contracts
# in contracts_text folder and the not detectable (scanned) ones into
# the contracts_scan folder (without extracting any text).
#
# 2. OCR.py, which took the contracts from the contracts_scan folder, OCR'd
# their contents and put the results in contracts_text folder as well.
#
# After optimisation, these two scripts have been merged together, because
# the intermediary step - copying contracts into the contracts_scan folder,
# was redundant (and once not required, there was also no need for two
# separate scripts).
#
# The automated decision-making process was simplified in the following fashion:
#
# - Does the source contract file contain computer-readable text?
#    -> Yes: Extract text and save both PDF and TXT in contracts_text folder.
#    -> No: OCR the scanned PDF and save both PDF and TXT
#           in the contracts_text folder (further processing does not care
#           about whether the original was textual or scanned).
#
# However, the OCR process runs multiple-fold times longer than direct
# extraction of text and by running just filter_text_contracts before, the user
# was free of waiting for the OCR process to finish in exchange to be able
# to further process textual contracts only (this is especially useful in
# "needs to be done fast" scenarios).
# Similarly, it was possible to process only OCR when required
# (e.g. afterwards or even in parallel, finishing later).
#
# In order not to lose this flexibility after the merge, the following
# options were added to the beginning of the script. The options
# are self-explanatory.
print("Please select one of the following options:")
print("\t[1] (fast) Process only textual contracts (skip scanned documents)")
print("\t[2] (slow) Process only scanned documents using OCR (skip textual documents)")
print("\t[3] (1+2)  Process both textual and scanned contracts")
print("\t[Any other key, e.g. 'Q'] Quit the process now")
answer = input("Your choice: ")

if answer in ('1', '2', '3'):
    process_level = int(answer)

print(f"Totally {number_of_contracts} available.")

if process_level > 0:
    while True:
        start = input(f"Please enter starting number (0 for the first one, max {number_of_contracts - 1}): ")

        if start.isnumeric() and 0 <= int(start) < number_of_contracts:
            start = int(start)
            break

        print(f"Invalid entry. Please enter number between 0 and {number_of_contracts - 1}.")

    dirpath = set(os.listdir(raw_dir))  # All contract dirs, which are IDs

    # Read IDs of contracts, excluding duplicates and contracts not having any attachment files:
    for i in range(start, number_of_contracts):
        attachments = ast.literal_eval(DB_clean.iloc[i, 20])

        contract_name = str(DB_clean.iloc[i, 1])
        contract_display_name = contract_name.strip()[:50] + "..." if len(contract_name) > 50 else contract_name
        contract_ID = str(DB_clean.iloc[i, 2])

        percentage = round(i / number_of_contracts * 100, 1)
        status = f"[{percentage:>5}%][t: {textual:>5}/s: {scanned:>5}/f: {failed:>4}]"

        # We need to have some attachments to proceed:
        if not attachments:
            print(f"{status} Skipping contract with no attachments, no. {i}, ID: {contract_ID}, name: {contract_display_name}")
            continue

        # The contract must not be a duplicate:
        if (contract_name, contract_ID) in control_db:
            print(f"{status} Skipping duplicate contract, no. {i}, ID: {contract_ID}, name: {contract_display_name}")
            continue

        control_db.add((contract_name, contract_ID))
        print(f"{status} Processing contract ID: {contract_ID}, name: {contract_display_name}")

        # If a contract with such ID is not downloaded to the disk, there is nothing to do:
        if contract_ID not in dirpath:
            print("\tNot found.")
            continue

        contract_dir = os.path.join(raw_dir, contract_ID)

        if not os.listdir(contract_dir):
            print(f"{status} Skipping nonexistent contract, no. {i}, ID: {contract_ID}, name: {contract_display_name}")
            continue

        # Clean up any mess from former processing - delete txt/png leftovers. If there is
        # an extension-less file and a "<same name>.pdf" copy of it, the copy is deleted
        # (the extension-less original is renamed again below).
        listed_dir = os.listdir(contract_dir)
        listed_dir_lower_case = [item.casefold() for item in listed_dir]

        for fl in listed_dir:
            full = os.path.join(contract_dir, fl)
            ext = os.path.splitext(fl)[1].casefold()

            if os.path.isfile(full) and ext in ('.txt', '.png'):
                os.remove(full)

            elif os.path.isfile(full) and ext == '' and fl.casefold() + '.pdf' in listed_dir_lower_case:
                os.remove(os.path.join(contract_dir, listed_dir[listed_dir_lower_case.index(fl.casefold() + '.pdf')]))

        # The following loop goes through files within the contract_ID folder:
        # 1. Files lacking an extension are renamed to .pdf (extensive testing proved that
        #    the absolute majority of them are PDF files).
        # 2. Word documents are converted to PDF first.
        # 3. Text is extracted directly if possible ("textual"), otherwise the PDF is OCR'd
        #    ("scanned"), depending on the user's choice above.
        target_id_dir = os.path.join(text_dir, contract_ID)

        for f in sorted(os.listdir(contract_dir)):
            source = os.path.join(contract_dir, f)

            if not os.path.isfile(source):
                continue

            print(f"\tProcessing file: {f}")

            ext = os.path.splitext(f)[1].casefold()
            word_kind = {'.docx': 'docx', '.doc': 'doc'}.get(ext)
            pdf = source

            if word_kind is None and ext != '.pdf':
                renamed = source + '.pdf'
                print(f"\t - {f}: invalid extension, changing to {f}.pdf...")
                os.rename(source, renamed)
                pdf = renamed

            if word_kind is not None:
                print(f"\t - This is a MS Word ({word_kind}) file. We need to convert it to pdf first...")
                pdf = convert_word_to_pdf(source, word_kind)

                if pdf is None:
                    print("\t - ERROR: conversion to PDF failed, skipping file.")
                    failed += 1
                    continue

            bare_name = os.path.basename(pdf)
            txt_name = bare_name + '.txt'

            print("\t - Analysing document...")
            text = extract_text(pdf)

            if text is None:
                print("\t - ERROR: pdftotext could not read the file (corrupt or encrypted?), skipping.")
                failed += 1

            # If the extracted text contains any non-whitespace characters, the PDF is "textual":
            elif re.sub(r'\s+', '', text, flags=re.UNICODE):
                if process_level in (1, 3):
                    os.makedirs(target_id_dir, exist_ok=True)

                    if word_kind is None:
                        print("\t - This is a textual document. Direct extraction of text successful.")

                    print(f"\t - Saving source document into the target folder as {target_id_dir}/{bare_name}")
                    print(f"\t - Saving generated text document as {target_id_dir}/{txt_name}")

                    # Copy, not move: the original source stays intact for debugging.
                    shutil.copy(pdf, os.path.join(target_id_dir, bare_name))

                    with open(os.path.join(target_id_dir, txt_name), 'w', encoding='utf-8') as fo:
                        fo.write(text)

                    textual += 1
                else:
                    print("\t - This is a textual document. Skipping on user request.")

            # No text at all - a scanned document, OCR is applied:
            else:
                if process_level in (2, 3):
                    if word_kind is None:
                        print("\t - This is a scanned document, OCR processing required.")
                    else:
                        print("\t - The document does not contain any text, just images. OCR processing required.")

                    text = ocr_pdf(pdf)

                    os.makedirs(target_id_dir, exist_ok=True)

                    print("\t - OCR process successful.")
                    print(f"\t - Saving source document into the target folder as {target_id_dir}/{bare_name}")
                    print(f"\t - Saving generated text document as {target_id_dir}/{txt_name}")

                    shutil.copy(pdf, os.path.join(target_id_dir, bare_name))

                    with open(os.path.join(target_id_dir, txt_name), 'w', encoding='utf-8') as fo:
                        fo.write(text)

                    scanned += 1
                else:
                    print("\t - This is a scanned document. Skipping on user request.")

            # The converted PDF is not kept in the raw folder (the original Word file is):
            if word_kind is not None and pdf and os.path.exists(pdf):
                os.remove(pdf)

    print(f"Finished: textual {textual}, scanned {scanned}, failed {failed}.")

else:
    print("Quitting...")
