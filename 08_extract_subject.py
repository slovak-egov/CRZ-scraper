# Marian Tihanyi | IDRP                                                 |
# --------------------------------------------------------------------  |
# Extracts the subject of the contract ("Predmet zmluvy") - up to 600   |
# characters following the heading - from the contract text files.     |
#                                                                       |
# 2026 fixes:                                                           |
# - Columns are read by name (the original used iloc[index, 3] for ID,  |
#   which was only correct after 06 had added an extra index column).  |
# - The first text file containing the heading wins; the original let   |
#   every later file overwrite it, so an attachment or an amendment     |
#   could replace the subject of the main contract.                     |
# - The error branch appended an extra element to the result list,      |
#   which made the final insert() fail on a length mismatch.            |
# --------------------------------------------------------------------  |

import os
import pandas as pd

working_dir = os.path.join(os.getcwd(), 'contracts_text')
SEARCH_STRINGS = ("predmet zmluvy", "úvodné ustanovenia")
EXCERPT_LENGTH = 600

# Import metadata from text_tagged file
DB = pd.read_csv('CRZ_DB_clean_text_tagged.csv', delimiter='|', dtype=str)
DB = DB.loc[:, ~DB.columns.str.startswith('Unnamed:')]

subject_data = []
count = DB.shape[0]


def find_subject(text):
    folded = text.casefold()

    for needle in SEARCH_STRINGS:
        position = folded.find(needle)

        if position >= 0:
            position += len(needle) + 1
            return text[position:position + EXCERPT_LENGTH]

    return None


for n, (index, row) in enumerate(DB.iterrows()):
    contract_id = str(row['ID'])
    contract_name = str(row['Nazov'])

    if len(contract_name) >= 80:
        contract_name = contract_name[0:76] + "..."

    print(f'Processing contract {n + 1} of {count}, ID: {contract_id}, title: {contract_name}, '
          f'[{round(n / max(count - 1, 1) * 100, 1):>5}]% completed.')

    subject = 'Nenájdené'
    contract_dir = os.path.join(working_dir, contract_id)

    try:
        files = sorted(f for f in os.listdir(contract_dir)
                       if f.endswith('.txt') and os.path.isfile(os.path.join(contract_dir, f)))

        for f in files:
            print(f'Loading file {f} and searching ', end='')

            with open(os.path.join(contract_dir, f), 'r', encoding='utf-8', errors='replace') as fo:
                text = fo.read().replace('\n', ' ')

            found = find_subject(text)

            if found is not None:
                subject = found
                print("... SUCCESS.")
                break

            print("... SEARCH STRING NOT FOUND.")

    except Exception as e:
        print(f"Error while processing - {e}, skipping...")

    subject_data.append(subject)

print("Inserting acquired data into the database...")
DB.insert(DB.columns.get_loc('ID') + 1, 'Predmet zmluvy', subject_data)

print("Saving the resulting DB file CRZ_DB_final.csv...")
DB.to_csv('CRZ_DB_final.csv', sep='|')

print("Done.")
