# Matej Badin | UHP | 2019                                              |
# Marian Tihanyi | IDRP | 2021                                          |
# 2026 rework: tag-based parsing instead of positional indexing.        |
# --------------------------------------------------------------------  |
# Packages needed :  lxml, pandas, os, json, shutil, collections, sys   |
# --------------------------------------------------------------------  |
# Parsing downloaded data from CRZ GOV obtained by download_dump script |
#                                                                       |
# Why the rework:                                                       |
# The original code flattened each <zmluva> element depth-first and     |
# took fields by position (result_list[5] = name, [2] = ID, ...). One   |
# missing or added optional element shifted every following field       |
# without any error. Only the first two attachments were read.          |
#                                                                       |
# How it works now:                                                     |
# 1. Calibration: the historical positions (POSITIONAL_FIELDS) are      |
#    applied to a sample of contracts and, for every field, the most    |
#    common (tag, occurrence) pair at that position is taken. The       |
#    result is saved to xml_field_map.json - check it once, edit it by  |
#    hand if needed. If the file exists, it is used as is (delete it or |
#    run with --recalibrate to rebuild it).                             |
# 2. Parsing: every field is looked up by its tag name (and occurrence  |
#    number, for tags used more than once), so missing optional         |
#    elements no longer shift the other fields.                         |
# 3. All <priloha> elements are read, not just the first two.           |
#    The Prilohy cell keeps the 2021 list format, so 02/03/04 still     |
#    work unchanged:                                                    |
#    [ID, name, (additional file, size, link), date, file, size, link]  |
#    repeated for every attachment.                                     |
# 4. Parse errors no longer stop the run with input(); they are logged  |
#    to parse_errors.log and the file is copied to Corrupted_XML_files. |
# --------------------------------------------------------------------  |

import os
import sys
import json
import shutil
from collections import Counter

import pandas as pd
from lxml import etree

et_parser = etree.XMLParser(encoding='utf-8', recover=True)

working_dir = os.path.join(os.getcwd(), 'CRZ_DB')
corrupted_dir = os.path.join(os.getcwd(), 'Corrupted_XML_files')
os.makedirs(corrupted_dir, exist_ok=True)

MAP_FILE = 'xml_field_map.json'
ATT_LINK_PREFIX = 'https://www.crz.gov.sk/data/att/'
ATTACHMENT_TAG = 'priloha'
CALIBRATION_SAMPLE = 5000

# Positions used by the 2019/2021 code in the depth-first flattening of one <zmluva>
# (index 0 is <zmluva> itself). Only used for calibration.
POSITIONAL_FIELDS = {
    'Nazov': 5,
    'ID': 2,
    'Inner-ID': 1,
    'Objednavatel_ICO': 21,
    'Objednavatel': 3,
    'Objednavatel_adresa': 22,
    'Dodavatel_ICO': 14,
    'Dodavatel': 4,
    'Dodavatel_adresa': 20,
    'Datum_zverejnenia': 13,
    'Datum_podpisu': 25,
    'Datum_platnosti': 7,
    'Datum_ucinnosti': 6,
    'Posledna_zmena': 17,
    'Cena_konecna': 9,
    'Cena_podpisana': 8,
    'Rezort': 12,
    'Typ': 24,
    'Stav': 15,
}

# Positions of the children of one <priloha> element, as used by the 2021 code.
POSITIONAL_ATTACHMENT_FIELDS = {
    'id': 0,
    'name': 1,
    'file': 2,
    'size': 3,
    'file_additional': 4,
    'size_additional': 5,
    'date': 6,
}

header = ['Index', 'Nazov', 'ID', 'Inner-ID', 'Objednavatel_ICO', 'Objednavatel', 'Objednavatel_adresa',
          'Dodavatel_ICO', 'Dodavatel', 'Dodavatel_adresa',
          'Datum_zverejnenia', 'Datum_podpisu', 'Datum_platnosti', 'Datum_ucinnosti', 'Posledna_zmena',
          'Cena_konecna', 'Cena_podpisana', 'Rezort', 'Typ', 'Stav', 'Prilohy', 'Dodatky']


def local_tag(element):
    return etree.QName(element).localname


def elements_in_order(node):
    # Depth-first list of elements (comments and processing instructions excluded).
    return [el for el in node.iter(etree.Element)]


def keyed(elements):
    # Returns a list of (tag, occurrence) keys aligned with the given elements.
    # occurrence = how many elements with the same tag came before this one.
    seen = Counter()
    keys = []
    for el in elements:
        tag = local_tag(el)
        keys.append((tag, seen[tag]))
        seen[tag] += 1
    return keys


def clean_text(text):
    if text is None:
        return None
    return ' '.join(text.split())


def xml_files():
    return [f for f in sorted(os.listdir(working_dir)) if os.path.isfile(os.path.join(working_dir, f))]


def calibrate(files):
    field_votes = {field: Counter() for field in POSITIONAL_FIELDS}
    att_votes = {field: Counter() for field in POSITIONAL_ATTACHMENT_FIELDS}
    sampled = 0

    for fl in files:
        try:
            root = etree.parse(os.path.join(working_dir, fl), et_parser).getroot()
        except Exception:
            continue

        if root is None:
            continue

        for contract in root:
            if not isinstance(contract.tag, str):
                continue

            keys = keyed(elements_in_order(contract))

            if len(keys) > max(POSITIONAL_FIELDS.values()):
                for field, pos in POSITIONAL_FIELDS.items():
                    field_votes[field][keys[pos]] += 1
                sampled += 1

            for att in contract.iter(ATTACHMENT_TAG):
                att_keys = keyed([el for el in att if isinstance(el.tag, str)])
                if len(att_keys) > max(POSITIONAL_ATTACHMENT_FIELDS.values()):
                    for field, pos in POSITIONAL_ATTACHMENT_FIELDS.items():
                        att_votes[field][att_keys[pos]] += 1

            if sampled >= CALIBRATION_SAMPLE:
                break

        if sampled >= CALIBRATION_SAMPLE:
            break

    if sampled == 0:
        sys.exit('Calibration failed: no complete contract found in CRZ_DB.')

    def resolve(votes):
        result = {}
        for field, counter in votes.items():
            if counter:
                (tag, occ), count = counter.most_common(1)[0]
                total = sum(counter.values())
                result[field] = {'tag': tag, 'occurrence': occ, 'agreement': round(count / total, 3)}
            else:
                result[field] = None
        return result

    mapping = {'sample_size': sampled,
               'contract': resolve(field_votes),
               'attachment': resolve(att_votes)}

    with open(MAP_FILE, 'w', encoding='utf-8') as fo:
        json.dump(mapping, fo, ensure_ascii=False, indent=2)

    return mapping


def print_mapping(mapping):
    print(f"Field map (from {MAP_FILE}, sample of {mapping.get('sample_size', '?')} contracts):")
    for section in ('contract', 'attachment'):
        for field, spec in mapping[section].items():
            if spec is None:
                print(f"  {section:>10}.{field:<22} -> NOT FOUND")
            else:
                warn = '  <-- low agreement, check' if spec.get('agreement', 1) < 0.9 else ''
                print(f"  {section:>10}.{field:<22} -> <{spec['tag']}> #{spec['occurrence']}"
                      f"  ({spec.get('agreement', '-')}){warn}")


def lookup(index, spec):
    if spec is None:
        return None
    el = index.get((spec['tag'], spec['occurrence']))
    return None if el is None else el.text


def parse_attachments(contract, att_map):
    result = []

    for att in contract.iter(ATTACHMENT_TAG):
        children = [el for el in att if isinstance(el.tag, str)]
        index = dict(zip(keyed(children), children))

        def get(field):
            return clean_text(lookup(index, att_map.get(field)))

        def to_int(value):
            try:
                return int(value)
            except (TypeError, ValueError):
                return 0

        att_id = get('id')
        name = get('name')
        file_base = get('file')
        size_base = get('size')
        file_add = get('file_additional')
        size_add = get('size_additional')
        date = get('date')

        if att_id is not None:
            result.append(att_id)

        result.append(name if name is not None else '')

        if file_add:
            result.append(file_add)
            result.append(to_int(size_add))
            result.append(ATT_LINK_PREFIX + file_add)

        if date is not None:
            result.append(date)

        if file_base and size_base is not None:
            result.append(file_base)
            result.append(to_int(size_base))
            result.append(ATT_LINK_PREFIX + file_base)

    return result


def main():
    files = xml_files()

    if not os.path.exists(MAP_FILE) or '--recalibrate' in sys.argv:
        print('Calibrating XML field map...')
        mapping = calibrate(files)
    else:
        with open(MAP_FILE, encoding='utf-8') as fo:
            mapping = json.load(fo)

    print_mapping(mapping)

    contract_map = mapping['contract']
    att_map = mapping['attachment']

    table = []
    errors = 0

    with open('parse_errors.log', 'w', encoding='utf-8') as log:
        for fl in files:
            try:
                root = etree.parse(os.path.join(working_dir, fl), et_parser).getroot()
                contracts = [c for c in root if isinstance(c.tag, str)] if root is not None else []

                print(f'Parsing file ... {fl}, number of contracts: {len(contracts)}')

                for i, contract in enumerate(contracts):
                    elements = elements_in_order(contract)
                    index = dict(zip(keyed(elements), elements))

                    row = [i]
                    for field in header[1:-2]:
                        row.append(clean_text(lookup(index, contract_map.get(field))))

                    row.append(parse_attachments(contract, att_map))
                    row.append('')  # Dodatky - filled by the amendment download in 03

                    table.append(row)

            except Exception as e:
                errors += 1
                print(f'Error parsing {fl}, {repr(e)}')
                log.write(f'{fl}\t{repr(e)}\n')
                shutil.copy(os.path.join(working_dir, fl), os.path.join(corrupted_dir, fl))

    pd.DataFrame(table, columns=header).to_csv('CRZ_DB_with_supplements.csv', sep='|')
    print(f'Done: {len(table)} contracts, {errors} files with errors (see parse_errors.log).')


if __name__ == '__main__':
    main()
