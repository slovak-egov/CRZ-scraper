# Matej Badin | UHP | 2019                                             |
# Marian Tihanyi | IDRP | 2021										   |
# -------------------------------------------------------------------- |
# Packages needed :  numpy, re, os, pandas                             |
# -------------------------------------------------------------------- |
# Tag and filter extracted tables based on keywords                    |
# -------------------------------------------------------------------- |

import os
import re
import pandas as pd
import ast
import shutil

from crz_keywords import normalise, load_categories


def natural_sort(l):
    convert = lambda text: int(text) if text.isdigit() else text.lower()
    alphanum_key = lambda key: [convert(c) for c in re.split('([0-9]+)', key)]
    return sorted(l, key=alphanum_key)


find_txt = re.compile('txt')
working_dir = os.getcwd() + '/contracts_relevant/'
final_dir = os.getcwd() + '/contracts_relevant_tables/'
extract_number = re.compile(r'\d+')

# Check if the "contracts_mandayrates_tables" directory exists.
# If yes, delete its contents. if no, create it:
if os.path.isdir(final_dir):
    shutil.rmtree(final_dir)
else:
    os.mkdir(final_dir)

# List all subdirectories with tables in working dir:
subdirectories = []

for ndir in os.listdir(working_dir):
    if os.path.exists(os.path.join(working_dir, ndir + "/tables")):
        if os.path.isdir(os.path.join(working_dir, ndir + "/tables")):
            if os.listdir(os.path.join(working_dir, ndir + "/tables")):
                subdirectories.append(ndir + '/tables/')

# Import file with keywords (shared loader/matcher with 04b, see crz_keywords.py):
# category = [name, keyword labels (column names), hits, hits_per_category, Keyword objects]
categories = [[name, [kw.label for kw in kws], [0] * len(kws), 0, kws] for name, kws in load_categories('keywords.txt')]

header_categories = [category[0] for category in categories]
header_keywords = []

# Import metadata from text_tagged file
DB_import = pd.read_csv('CRZ_DB_clean_text_tagged.csv', delimiter='|', dtype=str)

header_import = ['Nazov', 'ID', 'Inner-ID', 'Objednavatel_ICO', 'Objednavatel', 'Objednavatel_adresa', 'Dodavatel_ICO',
                 'Dodavatel', 'Dodavatel_adresa',
                 'Datum_zverejnenia', 'Datum_podpisu', 'Datum_platnosti', 'Datum_ucinnosti', 'Posledna_zmena',
                 'Cena_konecna', 'Cena_podpisana', 'Rezort', 'Typ',
                 'Prilohy_IDs', 'Prilohy_nazvy', 'Prilohy_odkazy', 'Prilohy_velkosti', 'Prilohy_datum', 'Pocet_stran',
                 'Pocet_tabuliek', 'Tabulky_strany', 'Pocet_znakov']

header_metadata = ['Nazov', 'ID', 'Inner-ID', 'Objednavatel_ICO', 'Objednavatel', 'Objednavatel_adresa',
                   'Dodavatel_ICO', 'Dodavatel', 'Dodavatel_adresa',
                   'Datum_zverejnenia', 'Datum_podpisu', 'Datum_platnosti', 'Datum_ucinnosti', 'Posledna_zmena',
                   'Cena_konecna', 'Cena_podpisana', 'Rezort', 'Typ',
                   'Prilohy_IDs', 'Prilohy_nazvy', 'Prilohy_odkazy', 'Prilohy_velkosti', 'Prilohy_datum', 'Pocet_stran',
                   'Tabulka_strana', 'Tabulka_cislo', 'Pocet_znakov']

len_header_import = len(header_import)
DB_import = DB_import.drop(DB_import.columns.difference(header_import), axis=1)

# Produce new header for the new file:
header_sum_cat = ['Výskyty']
header_categories = [category[0] for category in categories]
header_keywords = []

for category in categories:
    header_keywords = header_keywords + category[1]

header = header_metadata + header_sum_cat + header_categories + header_keywords + ['Tabulka_subor']

# Tag tables for each CSV table in each subdirectory,
# produce another CSV in which each row contains (meta)information about some table
N_dir = len(subdirectories)
row_list = []

# FIX 2026 (loop below):
# - Tables are sorted by their number in the file name as a list, not keyed in a dict
#   (duplicate numbers used to overwrite each other).
# - Metadata are taken by column NAME. The original copied columns by position, which put
#   Pocet_tabuliek into Tabulka_strana, the page into Tabulka_cislo and the table number
#   into Pocet_znakov.
metadata_by_id = {str(r['ID']): r for _, r in DB_import.iterrows()}


def table_number(file_name):
    found = re.search(r'_(\d+)\.csv$', file_name)
    return int(found.group(1)) if found else 0


for index, directory in enumerate(subdirectories):
    contract_id = directory.split('/')[0]
    print('Processing contract ID:', contract_id, '-', index + 1, 'of', N_dir)

    table_dir = os.path.join(working_dir, directory)
    tables = [f for f in os.listdir(table_dir) if
              os.path.isfile(os.path.join(table_dir, f)) and f[-4:].casefold() == ".csv"]

    # Sort tables according to number in table_..._number.csv
    tables = sorted(tables, key=lambda name: (table_number(name), name))

    row = metadata_by_id.get(contract_id)

    if row is None:
        print('\tContract not found in CRZ_DB_clean_text_tagged.csv, skipping.')
        continue

    try:
        table_pages = ast.literal_eval(str(row['Tabulky_strany']))
    except (ValueError, SyntaxError):
        table_pages = []

    for table in tables:
        with open(os.path.join(table_dir, table), 'r', encoding='utf-8', errors='replace') as fo:
            text = normalise(fo.read())

        for category in categories:
            category[3] = 0
            for j, keyword in enumerate(category[4]):
                category[2][j] = keyword.count(text)
                category[3] += category[2][j]

        local_index = table_number(table)

        record = {column: row[column] for column in header_metadata if column in row.index}
        record['Tabulka_cislo'] = local_index
        record['Tabulka_strana'] = table_pages[local_index - 1] if 0 < local_index <= len(table_pages) else 0

        record['Výskyty'] = sum(category[3] for category in categories)

        for category in categories:
            record[category[0]] = category[3]

        for category in categories:
            for keyword, hits in zip(category[1], category[2]):
                record[keyword] = hits

        record['Tabulka_subor'] = table
        row_list.append(record)

# Save unranked CSV table:
DB_export = pd.DataFrame(row_list, columns=header)
DB_export.to_csv('CRZ_DB_clean_tables.csv', header=header, sep='|')

print("Filtering out contracts...")

# Filter out all irrelevant tables and produce CSV, which has only tables with at least:
# - One job position, or:
# - One job description, or:
# - Total non-zero sum in the quantifier field.
# Note: This prerequisite together with corresponding code might be removed
# or significantly changed in the future, mainly due to the fact that it is
# incompatible with the need to have flexible code able to process
# any desired keywords from the keywords.txt file.
delete_rows = []

for index, row in DB_export.iterrows():
    print("Processing ID:", row['ID'], end="")

# if not(((float(row['Pozícia']) > 0) or (float(row['Popis práce']) > 0)) or (float(row['Kvantifikátor']) > 0)):
#	delete_rows.append(index)
#	print(" ... filtered out.")
#else:
#	print(" ... included.")

print('Number of tables : ', DB_export.shape[0], '| Filtered out : ', len(delete_rows))

DB_export = DB_export.drop(delete_rows)
DB_export.to_csv('CRZ_DB_clean_tables.csv', sep='|')

# Copy all relevant tables into directory _tables
for index, row in DB_export.iterrows():
    src_dir = working_dir + str(row['ID']) + '/tables/'
    dest_dir = final_dir + str(row['ID'])

    if not os.path.exists(dest_dir):
        os.makedirs(dest_dir)

    source = os.path.join(src_dir, str(row['Tabulka_subor']))
    destination = os.path.join(dest_dir, str(row['Tabulka_subor']))
    shutil.copy(source, destination)
