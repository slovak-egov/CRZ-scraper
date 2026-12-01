# Matej Badin | UHP | 2019                                             |
# Marian Tihanyi | IDRP | 2021										   |
# -------------------------------------------------------------------- |
# Packages needed :  numpy, re, os, pandas, ast                        |
# -------------------------------------------------------------------- |
# The script moves folders inlcuding their content for contracts,      |
# which are listed in the ...text_tagged.csv database into the		   |
# ./contracts_mandayrates/ folder.									   |
# This process might become integrated into one of other scripts       |
# in the future.													   |
# -------------------------------------------------------------------- |

import os
import shutil
import pandas as pd

source_dir = os.getcwd() + '/contracts_text/'
direction_dir = os.getcwd() + '/contracts_relevant/'

if not os.path.exists('contracts_relevant'):
    os.makedirs('contracts_relevant')

print("Loading database...")
DB_clean_tagged = pd.read_csv('CRZ_DB_clean_text_tagged.csv', delimiter='|', dtype=str)
total = DB_clean_tagged.shape[0]

for index, row in DB_clean_tagged.iterrows():
    percentage = index / total * 100
    contract = str(row['ID'])
    print(f"\r[{round(percentage, 1):>5}%] Copying contract ID: {contract}", end="")

    if not os.path.isdir(source_dir + contract):
        continue

    os.makedirs(direction_dir + contract, exist_ok=True)

    # FIX 2026: shutil instead of "cp" via shell (file names with spaces broke the copy).
    for name in os.listdir(source_dir + contract):
        src = os.path.join(source_dir + contract, name)
        if os.path.isfile(src):
            shutil.copy(src, os.path.join(direction_dir + contract, name))
