# Matej Badin    | UHP  | 2019                                          |
# Marian Tihanyi | IDRP | 2021: complete rework, see changelog below.   |
# ----------------------------------------------------------------------|
# Changelog 10/2021 - the following was implemented / remedied (in case |
# of issue or a problem):                                               |
#                                                                       |
# - Complete rework of download mechanism - instead of loading all the  |
#   names at once and downloading the files afterwards, everything      |
#   happens in an integrated fashion:                                   |
#   (loading - checking validity - downloading).                        |
#                                                                       |
# - The code no more puts all the PDF files in the same folder.         |
#   Rather than that, each contract ID has its very own folder, i.e.:   |
#   working_dir/<ID>/contract files. This way, original file names can  |
#   be preserved.                                                       |
#   All that makes manual navigation much easier later.                 |
#                                                                       |
# - Links to attachments contained in XML files have one or more of the |
#   following flaws:                                                    |
#                                                                       |
#   1. They might be nonfunctional at all, i.e. actual links changed.   |
#      The non-functional state might occur with all the links or only  |
#      some of them.                                                    |
#   2. The file name, which should contain contract ID followed by any  |
#      string, usually contains completely different ID, and/or         |
#      the naming convention, which actually might had been             |
#      a good idea once, is messed up in general, so one cannot rely    |
#      on it altogether (expecting certain naming format is therefore   |
#      deprecated and replaced with extracting actual file name from    |
#      either XML (if it is OK) and/or the live version of the subpage).|
#   2. They might correspond with the live version, but the attachment  |
#      does not exist (page HTML code contains links, but no files are  |
#      added.                                                           |
#   3. Even if functional, the total number of files / live links might |
#      be different from live version, which might result in downloading|
#      smaller number of files than available.                          |
#   4. Letter case issues - even if the link reads correctly, files     |
#      themselves sometimes have different letter case in extension,    |
#      e.g. PDF or Pdf instead of pdf. This is not reflected in the XML,|
#      while the website itself does not handle that (the code will not |
#      automatically repair a link broken because of letter case).      |
#      Live version of the website must contain working link, otherwise |
#      even manual download would not work (which happens, but          |
#      such a situation cannot be solved by scraping code).             |
#                                                                       |
# - Issues with files:                                                  |
#   1. Entirely missing PDF extension                                   |
#   2. Having zero size - i.e. corrupt / empty / nonexistent file       |
#                                                                       |
# - Handling duplicate contracts with same IDs                          |
# - Added Proxy support                                                 |
# - Handling the issue of random connection dropping (probably some     |
#   simple DDOS prevention algorithm or else - adding retry envelope    |
#   function).                                                          |
# --------------------------------------------------------------------  |
# Packages needed :  os, urllib.request, pandas, ast, requests,         |
#                    proxyhandler (own module, which enables internet   |
#                    connection via proxy), lxml, time and wraps from   |
#                    functools (for the "retry" decorator).             |
# --------------------------------------------------------------------  |

# Changelog 10/2026 - rework of the network layer and amendments:      |
#                                                                       |
# - AMENDMENTS (dodatky): the contract page now lists amendments in a   |
#   table under "Dodatky:". Each row links to the amendment's own page  |
#   (https://crz.gov.sk/<amendment ID>-sk/<slug>/), which has its own   |
#   attachments. They are downloaded into the parent contract's folder  |
#   with the prefix "dodatok_<amendment ID>_", so 04-09 pick them up    |
#   with the contract, and the origin of every file stays visible.      |
#   Amendment metadata (date, name, number, price with VAT, parties,    |
#   files) go to CRZ_DB_amendments.csv.                                 |
#   Amendments uploaded directly as attachments of the main contract    |
#   (example 3) are ordinary attachments and are downloaded as before.  |
#   An amendment published as a standalone contract without a link     |
#   from its parent (example 1) cannot be linked from the page; it is   |
#   downloaded as an ordinary contract if it passes the 02 filters.     |
#                                                                       |
# - The live page is now the primary source of attachment links, the   |
#   XML links are merged in (case-insensitive, by file name). The old   |
#   parser took find_class('row gx-2 py-2')[0][1], i.e. only the FIRST  |
#   attachment of the page.                                             |
#                                                                       |
# - Network: one requests.Session with automatic retries and back-off   |
#   (connection errors, 429 and 5xx), a proper proxies dictionary (the  |
#   old code passed a urllib ProxyHandler object to requests), a fixed  |
#   delay between requests and one GET per file (the old code did HEAD, |
#   HEAD and GET). "except A or B:" caught only A - gone.               |
#                                                                       |
# - Resumable: files already on disk (non-zero size) are not downloaded |
#   again, so a rerun continues where the previous one stopped.         |
#                                                                       |
# - download_report.csv: one row per contract - page found or not,     |
#   number of files, amendments, prices shown on the page              |
#   ("Zmluvne dohodnutá čiastka" and "Celková čiastka", the latter      |
#   including amendments) and errors.                                   |
# --------------------------------------------------------------------  |
# Packages needed :  pandas, requests, lxml, proxyhandler (optional,    |
#                    own module for proxy support)                      |
# --------------------------------------------------------------------  |

import os
import re
import ast
import csv
import time
from urllib.parse import urljoin, urlparse, unquote

import pandas as pd
import requests
from lxml import html as lh
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

try:
    import proxyhandler
except ImportError:
    proxyhandler = None

# ----------------------------------------------------------------------
# Settings
# ----------------------------------------------------------------------
CRZ_BASE = os.environ.get('CRZ_BASE_URL', 'https://www.crz.gov.sk').rstrip('/')
REQUEST_DELAY = 0.5            # seconds between requests - be polite, the server drops bursts
TIMEOUT = (10, 120)            # (connect, read) seconds
USER_AGENT = 'Mozilla/5.0 (compatible; CRZ-analysis-script)'
AMENDMENT_PREFIX = 'dodatok_'

working_dir = os.path.join(os.getcwd(), 'contracts')
os.makedirs(working_dir, exist_ok=True)

SK_MONTHS = {'január': 1, 'február': 2, 'marec': 3, 'apríl': 4, 'máj': 5, 'jún': 6, 'júl': 7,
             'august': 8, 'september': 9, 'október': 10, 'november': 11, 'december': 12}


# This is for printing coloured text to the console:
class Colour:
    CYAN = '\033[96m'
    BOLD = '\033[1m'
    END = '\033[0m'


# ----------------------------------------------------------------------
# Network
# ----------------------------------------------------------------------
def build_session():
    session = requests.Session()
    session.headers['User-Agent'] = USER_AGENT

    # Automatic retries with exponential back-off for dropped connections and server errors.
    # This replaces the old "retry" decorator.
    # Waits roughly 0, 2, 4, 8, 16 s - a dead link costs ~30 s, not minutes.
    retry = Retry(total=5, connect=5, read=5, status=5, backoff_factor=1,
                  status_forcelist=(429, 500, 502, 503, 504), allowed_methods=('GET', 'HEAD'),
                  respect_retry_after_header=True)
    adapter = HTTPAdapter(max_retries=retry)
    session.mount('http://', adapter)
    session.mount('https://', adapter)

    if proxyhandler is not None:
        http_proxy, https_proxy = proxyhandler.query_proxy()
        proxies = {}
        if http_proxy:
            proxies['http'] = http_proxy
        if https_proxy:
            proxies['https'] = https_proxy
        if proxies:
            session.proxies.update(proxies)
            print(f"Using proxy: {proxies}")

    return session


_last_request = [0.0]


def polite_get(session, url, **kwargs):
    wait = REQUEST_DELAY - (time.time() - _last_request[0])
    if wait > 0:
        time.sleep(wait)
    try:
        return session.get(url, timeout=TIMEOUT, allow_redirects=True, **kwargs)
    finally:
        _last_request[0] = time.time()


def fetch_page(session, urls):
    # Returns (final_url, html_text) of the first URL that works, or (None, None).
    for url in urls:
        try:
            response = polite_get(session, url)
        except requests.RequestException as e:
            print(f"\tPage {url}: {e.__class__.__name__}")
            continue

        if response.ok and 'html' in response.headers.get('Content-Type', 'text/html'):
            return response.url, response.text

        print(f"\tPage {url}: HTTP {response.status_code}")

    return None, None


def contract_page_urls(contract_id):
    return [f"{CRZ_BASE}/zmluva/{contract_id}/", f"{CRZ_BASE}/{contract_id}/"]


# ----------------------------------------------------------------------
# Page parsing
# ----------------------------------------------------------------------
def clean(text):
    return ' '.join((text or '').split())


def parse_money(text):
    # "1 140 622,31 €" -> 1140622.31; "-19 926,00 €" -> -19926.0
    value = re.sub(r'[^\d,.\-]', '', (text or '').replace('\xa0', ''))
    value = value.replace('.', '').replace(',', '.')
    try:
        return float(value)
    except ValueError:
        return None


def parse_sk_date(cell):
    # The amendment date cell holds three spans: "24.", "Máj", "2024".
    parts = [clean(s.text_content()) for s in cell.xpath('.//span')]
    if len(parts) >= 3:
        try:
            day = int(parts[0].rstrip('.'))
            month = SK_MONTHS.get(parts[1].casefold())
            year = int(parts[2])
            if month:
                return f"{year:04d}-{month:02d}-{day:02d}"
        except ValueError:
            pass
    return clean(cell.text_content())


def id_from_url(url):
    path = urlparse(url).path
    found = re.search(r'/zmluva/(\d+)', path) or re.match(r'/(\d+)(?:-[a-z]{2})?(?:/|$)', path)
    return found.group(1) if found else ''


def card_by_title(doc, titles):
    for card in doc.xpath('//div[contains(concat(" ", normalize-space(@class), " "), " card ")]'):
        header = card.xpath('./h2')
        if header and clean(header[0].text_content()) in titles:
            return card
    return None


def parse_contract_page(page_html, page_url):
    doc = lh.fromstring(page_html)
    info = {'attachments': [], 'amendments': [], 'price_signed': None, 'price_total': None}

    # Attachments: the "Príloha" card. Fallback: every /data/att/ link outside the amendments table.
    card = card_by_title(doc, ('Príloha', 'Prílohy'))
    anchors = card.xpath('.//a[@href]') if card is not None else \
        doc.xpath('//a[contains(@href, "/data/att/")][not(ancestor::table)]')

    for a in anchors:
        href = a.get('href')
        if '/data/att/' not in href:
            continue

        described = a.get('aria-describedby') or ''          # e.g. fileSize_text_8774583
        kind = 'scan' if '_scan_' in described else ('text' if '_text_' in described else '')
        size_el = doc.xpath(f'//*[@id="{described}"]') if described else []

        info['attachments'].append({
            'url': urljoin(page_url, href),
            'name': clean(a.text_content()),
            'kind': kind,
            'attachment_id': described.rsplit('_', 1)[-1] if described else '',
            'size_label': clean(size_el[0].text_content()) if size_el else '',
        })

    # Prices shown on the page:
    price_card = card_by_title(doc, ('Cenové plnenie',))
    if price_card is not None:
        for label in price_card.xpath('.//span[contains(., "Zmluvne dohodnutá")]'):
            value = label.getnext()
            info['price_signed'] = parse_money(value.text_content()) if value is not None else None
        for label in price_card.xpath('.//strong[contains(., "Celková")]'):
            value = label.getnext()
            info['price_total'] = parse_money(value.text_content()) if value is not None else None

    # Amendments: the table under the "Dodatky:" heading.
    for table in doc.xpath('//table[contains(@class, "table_list")]'):
        heading = table.xpath('preceding::h2[1]')
        if heading and not clean(heading[0].text_content()).casefold().startswith('dodatk'):
            continue

        for order, tr in enumerate(table.xpath('./tbody/tr | ./tr[td]'), start=1):
            cells = tr.xpath('./td')
            link = tr.xpath('.//td[contains(@class, "cell2")]//a[@href]') or tr.xpath('.//a[@href]')
            if not cells or not link:
                continue

            url = urljoin(page_url, link[0].get('href'))
            number = tr.xpath('.//td[contains(@class, "cell2")]//span')

            info['amendments'].append({
                'order': order,
                'amendment_id': id_from_url(url),
                'url': url,
                'date': parse_sk_date(cells[0]),
                'name': clean(link[0].text_content()),
                'number': clean(number[0].text_content()) if number else '',
                'price_with_vat': parse_money(cells[2].text_content()) if len(cells) > 2 else None,
                'supplier': clean(cells[3].text_content()) if len(cells) > 3 else '',
                'purchaser': clean(cells[4].text_content()) if len(cells) > 4 else '',
            })

    return info


# ----------------------------------------------------------------------
# Downloading
# ----------------------------------------------------------------------
def file_name_from_url(url):
    name = unquote(os.path.basename(urlparse(url).path))
    # File ending with dot, but no extension, is invalid and would not be saved normally:
    return name[:-1] if name.endswith('.') else name


def merge_links(page_links, xml_links):
    # Live page first; XML links whose file name (case-insensitive) is not on the page are added.
    result, seen = [], set()
    for url in list(page_links) + list(xml_links):
        key = file_name_from_url(url).casefold()
        if key and key not in seen:
            seen.add(key)
            result.append(url)
    return result


def download_file(session, url, target):
    # Returns 'ok', 'exists', 'empty' or an error string.
    if os.path.exists(target) and os.path.getsize(target) > 0:
        return 'exists'

    try:
        response = polite_get(session, url, stream=True)
    except requests.RequestException as e:
        return f"error: {e.__class__.__name__}"

    if not response.ok:
        return f"error: HTTP {response.status_code}"

    partial = target + '.part'
    size = 0

    try:
        with open(partial, 'wb') as fo:
            for chunk in response.iter_content(chunk_size=1 << 16):
                fo.write(chunk)
                size += len(chunk)
    except requests.RequestException as e:
        if os.path.exists(partial):
            os.remove(partial)
        return f"error: {e.__class__.__name__}"

    if size == 0:
        os.remove(partial)
        return 'empty'

    os.replace(partial, target)
    return 'ok'


def download_links(session, links, target_dir, prefix=''):
    os.makedirs(target_dir, exist_ok=True)
    stats = {'ok': 0, 'exists': 0, 'empty': 0, 'error': 0}
    files = []

    for url in links:
        name = prefix + file_name_from_url(url)
        status = download_file(session, url, os.path.join(target_dir, name))
        key = 'error' if status.startswith('error') else status
        stats[key] += 1

        if key in ('ok', 'exists'):
            files.append(name)

        print(f"\t\t{name}: {status}")

    return stats, files


# ----------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------
def xml_links_from_cell(cell):
    # Links from the Prilohy cell (01 format): a link preceded by its size; zero-size files are skipped.
    try:
        attachments = ast.literal_eval(cell)
    except (ValueError, SyntaxError):
        return []

    links = []
    for j in range(1, len(attachments)):
        if str(attachments[j]).startswith(('https://', 'http://')) and str(attachments[j - 1]).isnumeric() \
                and int(attachments[j - 1]) > 0:
            links.append(attachments[j])
    return links


def main():
    db_clean = pd.read_csv('CRZ_DB_clean.csv', delimiter='|', dtype=str)
    number_of_contracts = db_clean.shape[0]

    start = input("Please enter starting number of contract ('1' for the first one, Enter = 1): ").strip()
    s = int(start) - 1 if start.isnumeric() and 1 <= int(start) <= number_of_contracts else 0
    print(f"Starting with contract no. {s + 1} of {number_of_contracts}. Files already on disk are skipped.")

    session = build_session()
    processed = set()
    totals = {'ok': 0, 'exists': 0, 'empty': 0, 'error': 0}
    duplicates = 0
    no_page = 0

    report_header = ['ID', 'page_url', 'page_found', 'attachments_page', 'attachments_xml', 'files_ok',
                     'files_existing', 'files_empty', 'files_error', 'amendments', 'amendment_files',
                     'price_signed_page', 'price_total_page', 'note']
    amend_header = ['parent_ID', 'amendment_ID', 'order', 'date', 'name', 'number', 'price_with_vat',
                    'supplier', 'purchaser', 'url', 'page_found', 'files']

    # A run from contract 1 starts both CSVs fresh; a run resumed from a later contract
    # appends to them, so the rows of the interrupted run are kept.
    mode = 'w' if s == 0 else 'a'
    report_new = mode == 'w' or not os.path.exists('download_report.csv')
    amend_new = mode == 'w' or not os.path.exists('CRZ_DB_amendments.csv')

    with open('download_report.csv', mode, newline='', encoding='utf-8') as rf, \
            open('CRZ_DB_amendments.csv', mode, newline='', encoding='utf-8') as af:
        report = csv.DictWriter(rf, report_header, delimiter='|')
        amend = csv.DictWriter(af, amend_header, delimiter='|')
        if report_new:
            report.writeheader()
        if amend_new:
            amend.writeheader()

        for i in range(s, number_of_contracts):
            row = db_clean.iloc[i]
            cid = str(row['ID'])

            print(f"*** Contract number {i + 1} out of {number_of_contracts}, ID: {cid} ***")

            if cid in processed:
                print(f"\tID {cid} is a duplicate record - skipping.")
                duplicates += 1
                continue
            processed.add(cid)

            target_dir = os.path.join(working_dir, cid)
            xml_links = xml_links_from_cell(row['Prilohy'])

            page_url, page_html = fetch_page(session, contract_page_urls(cid))
            info = parse_contract_page(page_html, page_url) if page_html else None

            if info is None:
                no_page += 1
                print("\tLive page not available, using links from XML only.")

            page_links = [a['url'] for a in info['attachments']] if info else []
            links = merge_links(page_links, xml_links)

            print(f"\tAttachments: {len(page_links)} on page, {len(xml_links)} in XML, {len(links)} to download.")
            stats, _ = download_links(session, links, target_dir) if links else (dict.fromkeys(totals, 0), [])

            # Amendments:
            amendment_files = 0
            amendments = info['amendments'] if info else []

            for am in amendments:
                print(f"\tAmendment {am['order']}: ID {am['amendment_id']} - {am['name'][:70]}")
                am_url, am_html = fetch_page(session, [am['url']] + (contract_page_urls(am['amendment_id']) if am['amendment_id'] else []))
                am_info = parse_contract_page(am_html, am_url) if am_html else None
                am_files = []

                if am_info and am_info['attachments']:
                    prefix = f"{AMENDMENT_PREFIX}{am['amendment_id'] or am['order']}_"
                    am_stats, am_files = download_links(session, [a['url'] for a in am_info['attachments']], target_dir, prefix)
                    for k in totals:
                        stats[k] += am_stats[k]
                    amendment_files += len(am_files)
                elif am_info is None:
                    print("\t\tAmendment page not available.")
                else:
                    print("\t\tAmendment has no attachments.")

                amend.writerow({
                    'parent_ID': cid, 'amendment_ID': am['amendment_id'], 'order': am['order'],
                    'date': am['date'], 'name': am['name'], 'number': am['number'],
                    'price_with_vat': am['price_with_vat'], 'supplier': am['supplier'],
                    'purchaser': am['purchaser'], 'url': am['url'],
                    'page_found': am_info is not None, 'files': ', '.join(am_files),
                })

            for k in totals:
                totals[k] += stats[k]

            report.writerow({
                'ID': cid, 'page_url': page_url or '', 'page_found': info is not None,
                'attachments_page': len(page_links), 'attachments_xml': len(xml_links),
                'files_ok': stats['ok'], 'files_existing': stats['exists'], 'files_empty': stats['empty'],
                'files_error': stats['error'], 'amendments': len(amendments), 'amendment_files': amendment_files,
                'price_signed_page': info['price_signed'] if info else '',
                'price_total_page': info['price_total'] if info else '',
                'note': '' if links else 'no attachment links',
            })
            rf.flush()
            af.flush()

            print(f"\t\t{Colour.BOLD}{Colour.CYAN}[{round((i + 1) / number_of_contracts * 100, 1)}%]{Colour.END} "
                  f"downloaded: {totals['ok']}, already on disk: {totals['exists']}, empty: {totals['empty']}, "
                  f"errors: {totals['error']}, duplicates: {duplicates}, no live page: {no_page}")

    # The final report:
    print('')
    print(f"Files downloaded: {totals['ok']}, already on disk: {totals['exists']}, empty on server: {totals['empty']}, failed: {totals['error']}.")
    print(f"Contracts without live page: {no_page}; duplicate records: {duplicates}.")
    print("Per-contract details: download_report.csv; amendments: CRZ_DB_amendments.csv.")


if __name__ == '__main__':
    main()
