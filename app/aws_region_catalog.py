"""Anonymous catalog from public AWS General Reference and EC2 region lists.

These sources cover regions listed in the references, not account opt-in,
S3 service availability or regions not present in either public document.
Invalid/partial results must not replace the last successful snapshot.
"""
from html.parser import HTMLParser
import re
from urllib.request import HTTPRedirectHandler, Request, build_opener

URL = 'https://docs.aws.amazon.com/general/latest/gr/rande.html'
SUPPLEMENT_URL = 'https://docs.aws.amazon.com/ec2/latest/instancetypes/ec2-instance-regions.html'
REGION_CODE = re.compile(r'^[a-z]{2,8}(?:-[a-z0-9]+)+-[0-9]+$')
MAX_REGIONS = 200
MAX_BYTES = 2 * 1024 * 1024


class CatalogError(ValueError):
    pass


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        raise CatalogError('Redirecionamento não permitido na consulta de regiões')


class _Tables(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.depth = 0
        self.tables, self.rows, self.row, self.cell = [], None, None, None

    def handle_starttag(self, tag, attrs):
        if tag == 'table':
            self.depth += 1
            if self.depth == 1: self.rows = []
        elif self.depth == 1 and tag == 'tr': self.row = []
        elif self.depth == 1 and self.row is not None and tag in ('td', 'th'): self.cell = []

    def handle_data(self, value):
        if self.depth == 1 and self.cell is not None: self.cell.append(value)

    def handle_endtag(self, tag):
        if self.depth == 1 and tag in ('td', 'th') and self.cell is not None:
            self.row.append(' '.join(''.join(self.cell).split()))
            self.cell = None
        elif self.depth == 1 and tag == 'tr' and self.row is not None:
            self.rows.append(self.row)
            self.row = None
        elif tag == 'table' and self.depth:
            if self.depth == 1: self.tables.append(self.rows)
            self.depth -= 1


class _RegionHeadings(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.collecting = False
        self.parts = []
        self.headings = []

    def handle_starttag(self, tag, attrs):
        if tag == 'h2':
            self.collecting = True
            self.parts = []

    def handle_data(self, value):
        if self.collecting: self.parts.append(value)

    def handle_endtag(self, tag):
        if tag == 'h2' and self.collecting:
            self.headings.append(' '.join(''.join(self.parts).split()))
            self.collecting = False


def parse_public_region_catalog(content):
    if not isinstance(content, bytes) or not content or len(content) > MAX_BYTES:
        raise CatalogError('Resposta AWS vazia ou maior que o limite')
    try:
        page = content.decode('utf-8', errors='strict')
    except UnicodeDecodeError as error:
        raise CatalogError('Codificação da resposta AWS inválida') from error
    parser = _Tables()
    parser.feed(page)
    matches = [table for table in parser.tables if table and len(table[0]) == 2
               and [cell.casefold() for cell in table[0]] == ['name', 'code']]
    if len(matches) != 1: raise CatalogError('Tabela pública de regiões não identificada')
    regions = {}
    for row in matches[0][1:]:
        if len(row) != 2: raise CatalogError('Linha de região AWS inválida')
        name, code = row
        if not name or len(name) > 200 or len(code) > 64 or not REGION_CODE.fullmatch(code) or code in regions:
            raise CatalogError('Região AWS inválida ou duplicada')
        regions[code] = name
        if len(regions) > MAX_REGIONS: raise CatalogError('Limite de regiões excedido')
    if len(regions) < 10 or not {'us-east-1', 'sa-east-1'}.issubset(regions):
        raise CatalogError('Tabela AWS parece incompleta')
    return [{'code': code, 'name': regions[code]} for code in sorted(regions)]


def parse_supplemental_region_catalog(content):
    if not isinstance(content, bytes) or not content or len(content) > MAX_BYTES:
        raise CatalogError('Resposta AWS complementar vazia ou maior que o limite')
    try:
        page = content.decode('utf-8', errors='strict')
    except UnicodeDecodeError as error:
        raise CatalogError('Codificação da resposta AWS complementar inválida') from error
    parser = _RegionHeadings()
    parser.feed(page)
    regions = {}
    for heading in parser.headings:
        parts = re.split(r'\s+[—–]\s+', heading, maxsplit=1)
        if len(parts) != 2: continue
        name, code = parts
        if not REGION_CODE.fullmatch(code): continue
        if not name or len(name) > 200 or len(code) > 64 or code in regions:
            raise CatalogError('Região AWS complementar inválida ou duplicada')
        regions[code] = name
        if len(regions) > MAX_REGIONS: raise CatalogError('Limite de regiões excedido')
    if len(regions) < 10 or not {'us-east-1', 'sa-east-1'}.issubset(regions):
        raise CatalogError('Lista AWS complementar parece incompleta')
    return [{'code': code, 'name': regions[code]} for code in sorted(regions)]


def fetch_public_region_catalog(*, opener=None):
    """Fetch fixed AWS HTTPS references anonymously; no AWS SDK or secret."""
    opener = opener or build_opener(_NoRedirect())
    def fetch(url):
        request = Request(url, headers={'User-Agent': 'raijin-aws-region-catalog/1', 'Accept': 'text/html'})
        with opener.open(request, timeout=20) as response:
            if response.geturl() != url: raise CatalogError('Origem da resposta AWS inesperada')
            declared = response.headers.get_all('Content-Length', [])
            if len(declared) > 1 or (declared and (len(declared[0]) > 10 or not re.fullmatch(r'[0-9]+', declared[0]))):
                raise CatalogError('Tamanho declarado da resposta AWS inválido')
            if declared and int(declared[0]) > MAX_BYTES:
                raise CatalogError('Resposta AWS maior que o limite')
            body = response.read(MAX_BYTES + 1)
            if declared and len(body) != int(declared[0]):
                raise CatalogError('Resposta AWS incompleta ou com tamanho inconsistente')
            return body
    primary = parse_public_region_catalog(fetch(URL))
    supplementary = parse_supplemental_region_catalog(fetch(SUPPLEMENT_URL))
    merged = {entry['code']: entry['name'] for entry in supplementary}
    merged.update({entry['code']: entry['name'] for entry in primary})
    if len(merged) > MAX_REGIONS: raise CatalogError('Limite de regiões excedido')
    return [{'code': code, 'name': merged[code]} for code in sorted(merged)]
