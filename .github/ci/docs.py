"""Check the inline Markdown links, fenced JSON and standalone figures used here."""

import json
from pathlib import Path
import re
from urllib.parse import unquote, urlsplit
import xml.etree.ElementTree as ET


pages = [Path('README.md'), *Path('docs').rglob('*.md')]
anchors = {}
links = []
for page in pages:
    text = page.read_text()
    for body in re.findall(r'^```json\n(.*?)^```', text, re.M | re.S):
        json.loads(body)
    prose = re.sub(r'^```[^\n]*\n.*?^```', '', text, flags=re.M | re.S)
    names = set(re.findall(r'<a name="([^"]+)"', prose))
    for heading in re.findall(r'^#+ (.+)$', prose, re.M):
        names.add(re.sub(r'[^\w -]', '', heading.lower()).replace(' ', '-'))
    anchors[page.resolve()] = names
    links.extend((page, urlsplit(url)) for url in re.findall(r'\]\(([^)]+)\)', prose))

for page, link in links:
    if link.scheme in ('http', 'https', 'mailto'):
        continue
    path = (page.parent / unquote(link.path) if link.path else page).resolve()
    if not path.is_relative_to(Path.cwd()) or not path.exists():
        raise ValueError(f'{page}: missing or non-local path {link.path}')
    if link.fragment and unquote(link.fragment) not in anchors.get(path, set()):
        raise ValueError(f'{page}: unresolved fragment {link.geturl()}')

for path in Path('examples').rglob('*.json'):
    json.loads(path.read_text())
for path in Path('docs').rglob('*.svg'):
    root = ET.parse(path).getroot()
    ids = [node.attrib['id'] for node in root.iter() if 'id' in node.attrib]
    refs = set(root.attrib.get('aria-labelledby', '').split())
    refs.update(re.findall(r'url\(#([^)]+)\)', path.read_text()))
    if not (root.get('viewBox') and root.findtext('{*}title') and root.findtext('{*}desc')
            and len(ids) == len(set(ids)) and refs.issubset(ids)):
        raise ValueError(f'{path}: missing description, duplicate ID or missing reference')
print(f'Checked {len(pages)} Markdown pages, examples and SVGs')
