# Matej Badin | UHP | 2019                                              |
# Marian Tihanyi | IDRP | 2021											|
# ----------------------------------------------------------------------|
# Changelog 10/2021:							 						|
# The filtering options were enhanced by:								|
# 	- Total minimum contract value (total amount of money paid for		|
# 	  contracted services)												|
# 	- Soonest publishing date (keep all the contracts after that date)	|
# --------------------------------------------------------------------  |
# Packages needed :  pandas, re											|
# --------------------------------------------------------------------  |
# Filter contracts from supplier list                                   |

import pandas as pd
import re
import math


# Recursive function date_is_equal_or_later()
#
# Returns if date1 is equal or later than date2. The processing takes place as follows:
#
# 1. Level 0 of both dates (year) is compared:
# 		- If year of date1 is later than year of date2, True is returned.
# 		- If year of date2 is later than year of date1, False is returned.
# 		- If both years are the same, level is incremented by 1 and the function calls
# 		  itself again (in deeper level) ->
# 		  ->
# 2. Level 1 of both dates (month) is compared:
# 		- If month of date1 is later than month of date2, True is returned.
# 		- If month of date2 is later than month of date1, False is returned.
# 		- If both months are the same, level is incremented by 1 and the function calls
# 		  itself again (in deeper level) ->
# 		  ->
# 3. Level 2 of both dates (day) is compared:
# 		- The drill is the same (either one value is bigger or smaller, or in case both
# 		  values are equal, deeper level is required). ->
# 		  ->
# ...
# 6. As the last possible recursive run, level 5 of both dates (seconds) is compared:
# 		- In case either seconds value is bigger or smaller, respective value is
# 		  returned.
# 		- In case both seconds values are equal, True is returned, which is a more
# 	      philosophical than numeric issue - the function is called
# 	      "date_is_equal_or_later", which means that in case both dates are equal
# 	      to the second, date1 is equal to date2, so that in order to follow
# 	      the function's name, it must return True.
# 		  In case the name was "date_is_later" (without the "equal" wording),
# 		  it would return False.
#
# Parameters:
# -----------
# date1, date2 =	The submitted dates must be in the following format:
# 					YYYY-MM-DD hh:mm:ss
# 					The actual placing of delimiters might differ (although there
# 					would not be much of a use for that), but there always must be
# 					maximum one delimiter of a kind between two values, from
# 					the following group: dash, space, colon).
#
# level =			Level of recursion for the function to know which value
# 					to extract from the dates:
# 					(year, month, day, hour, minute, second).
#
# Return value:
# -------------
# True =			date1 is equal or later than date2
# False =			date2 is later than date1
# None =			malformed dates were submitted to the function (ValueError)
#
def date_is_equal_or_later(date1, date2, level):
    date_time = [re.split(r"[\-\ \:]", date1, maxsplit=6), re.split(r"[\-\ \:]", date2, maxsplit=6)]

    try:
        if int(date_time[0][level]) < int(date_time[1][level]):
            return False

        elif int(date_time[0][level]) > int(date_time[1][level]):
            return True

        elif int(date_time[0][level]) == int(date_time[1][level]):
            if level < 5:
                level += 1
                return date_is_equal_or_later(date1, date2, level)

            else:
                return True

    except ValueError:
        return None

    # FIX 2026: dates without time part (or equal up to the last available level)
    # raised an uncaught IndexError:
    except IndexError:
        return True


print("Loading contracts database, please wait...")

DB = pd.read_csv('CRZ_DB_with_supplements.csv', delimiter='|', dtype=str)
print('DB of contracts loaded to memory.')
print('Filtering relevant contracts')
number_of_contracts = DB.shape[0]

input_ok = False
contract_vol = 0.0  # We want to let the interpreter know that this is a float, not integer.
test_date = ""

# Minimum contract financial volume - user input including verification:
while input_ok is False:
    query = input(
        "Please enter minimum financial volume of contract to include (leave blank to omit filtering by financial volume): ")

    try:
        if query != "":
            contract_vol = float(query)

            if contract_vol < 0:
                contract_vol = abs(contract_vol)
                print(f"Negative values are not allowed. Using absolute value of {contract_vol} for input.")
        else:
            contract_vol = 0

        input_ok = True
    except:
        print("Invalid input. Try again.")

# The soonest publishing date of a contract - user input including verification:
input_ok = False

while input_ok is False:
    query = input(
        "Please enter starting date of contract publishing to include in formats YYYY-MM-DD or YYYY-MM-DD hh:mm:ss (leave blank to omit filtering by date): ")

    if not re.search(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}", query) is None:
        test_date = query
        input_ok = True

    elif not re.search(r"\d{4}-\d{2}-\d{2}", query) is None:
        print("Since no time was entered, assuming 00:00:00 as reference time.")
        test_date = query + " 00:00:00"
        input_ok = True

    elif query == "":
        print(
            "Disabling filtering by date (automatically including all contracts meeting other criteria regardless of date).")
        test_date = "2011-01-01 00:00:00"
        input_ok = True

    else:
        print("Invalid input. Try again.")

input_ok = False

while input_ok is False:
    print("")
    print("Please select one of the following options:")
    print("1: Filter by suppliers' CIN only (companies.csv)")
    print("2: Filter by state administration institution only (resorts.csv)")
    print("3: Filter by suppliers' CIN and by state administration institusion (both companies.csv and resorts.csv)")
    print("4: Do not filter by either supplier or resort.")
    query = input("Your choice: ")

    if query.isnumeric():
        if 1 <= int(query) <= 4:
            input_ok = True
        else:
            print("The number must be between 1 and 4.")
    else:
        print("The choice must be a number.")

input("Press any key to start the process.")

# ---------------------------------------------------------------------------------------
# 2026 changes (filter loop below):
# - Columns are addressed by name instead of position (iloc).
# - Duplicates: the same contract ID can appear in several daily exports. The original
#   kept the FIRST occurrence (= oldest version, since files are processed chronologically).
#   Now the LATEST version per ID is kept (highest Posledna_zmena; ties -> later export).
# - Minimum financial volume is checked against Cena_konecna (falls back to
#   Cena_podpisana when Cena_konecna is empty or zero). The original used Cena_podpisana.
# - IČO comparison is normalised (digits only, padded to 8 places), so leading zeros lost
#   in Excel-edited companies.csv no longer cause silent misses.
# - Resort filter works with any number of columns in resorts.csv (was hardcoded to 3).
# - The "no attachments" check now applies to option 4 as well.
# - Membership tests use sets (the original list lookups were O(n^2) on the full DB).
# ---------------------------------------------------------------------------------------


def normalise_ico(value):
    digits = re.sub(r'\D', '', str(value))
    return digits.zfill(8) if digits else ''


def normalise_name(value):
    return str(value).upper().replace(' ', '')


def to_float(value):
    try:
        number = float(str(value).replace(',', '.').replace(' ', ''))
        return None if math.isnan(number) else number
    except ValueError:
        return None


choice = int(query)

# The companies.csv file contains data about a narrow list of companies
# and their CINs for CIN-based filtering:
if choice in (1, 3):
    companies = pd.read_csv('companies.csv', delimiter='|', dtype=str)
    companies = {normalise_ico(x) for x in companies['ICO'].dropna()}
    companies.discard('')

if choice in (2, 3):
    resorts = pd.read_csv('resorts.csv', delimiter='|', dtype=str)
    resort_names = [normalise_name(x) for col in resorts.columns for x in resorts[col].dropna()]
    resort_names = [x for x in resort_names if x]

# Latest version of every contract ID:
last_change = pd.to_datetime(DB['Posledna_zmena'], errors='coerce')
latest_rows = set(
    DB.assign(_lz=last_change)
      .sort_values('_lz', kind='stable', na_position='first')
      .groupby('ID', sort=False)
      .tail(1)
      .index
)

remove = []
reasons = {
    -1: "discarded for non-matching resort.",
    1: "discarded for non-matching supplier CIN.",
    2: "discarded for nonexistent attachments.",
    3: "discarded for low total financial volume.",
    4: "discarded for being published before threshold date.",
    5: "discarded for being an older version / duplicate of another record.",
}
kept = 0

for i, (row_index, row) in enumerate(DB.iterrows()):
    percentage = i / number_of_contracts * 100
    name = str(row['Nazov'])

    print(
        f"\r{round(percentage, 1):>5}% completed. Item no: {i:>10}, saved: {kept:>10} and discarded {len(remove):>10} of {number_of_contracts:>10}, ID: {str(row['ID']):>10},"
        f"name: {name if len(name) < 50 else name[:46] + '...'}".ljust(171),
        end=" -> "
    )

    tosslevel = 0
    attachments = str(row['Prilohy'])

    if choice in (1, 3) and normalise_ico(row['Dodavatel_ICO']) not in companies:
        tosslevel = 1

    if tosslevel == 0 and choice in (2, 3):
        purchaser = normalise_name(row['Objednavatel'])
        if not any(r in purchaser for r in resort_names):
            tosslevel = -1

    if tosslevel == 0 and (attachments in ('[]', '', 'nan') or 'https://' not in attachments):
        tosslevel = 2

    if tosslevel == 0:
        price = to_float(row['Cena_konecna'])
        if not price:
            price = to_float(row['Cena_podpisana'])

        # If price is missing or gibberish, the contract is excluded by default:
        if price is None or price < contract_vol:
            tosslevel = 3

    if tosslevel == 0 and test_date != "":
        if date_is_equal_or_later(str(row['Datum_zverejnenia']), test_date, 0) is not True:
            tosslevel = 4

    if tosslevel == 0 and row_index not in latest_rows:
        tosslevel = 5

    if tosslevel == 0:
        kept += 1
        print("saved in target database.")
    else:
        remove.append(row_index)
        print(reasons[tosslevel])

print('')
print('Found relevant: ', kept, ' out of ', number_of_contracts)

# Clean irrelevant
DB_clean = DB.drop(index=remove)

# Replace new lines with spaces in the metadata columns:
text_columns = ['Nazov', 'Objednavatel', 'Objednavatel_adresa', 'Dodavatel', 'Dodavatel_adresa']
for col in text_columns:
    DB_clean[col] = DB_clean[col].str.strip().str.replace('\n', ' ', regex=False)

# Produce the rest (same column layout as before, so 03 and 04 keep working):
header = ['Nazov', 'ID', 'Inner-ID', 'Objednavatel_ICO', 'Objednavatel', 'Objednavatel_adresa', 'Dodavatel_ICO',
          'Dodavatel', 'Dodavatel_adresa',
          'Datum_zverejnenia', 'Datum_podpisu', 'Datum_platnosti', 'Datum_ucinnosti', 'Posledna_zmena', 'Cena_konecna',
          'Cena_podpisana', 'Rezort', 'Typ', 'Stav', 'Prilohy', 'Dodatky']

DB_clean[header].reset_index(drop=True).to_csv('CRZ_DB_clean.csv', sep='|')
