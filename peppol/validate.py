"""Offline UBL 2.1 and Peppol BIS Billing validator. One invoice per process."""

import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
from zipfile import ZipFile

from lxml import etree
from saxonche import PySaxonProcessor


MANIFEST_SHA256 = "4d04815881c2409f7439558b88c54f00ea3cb02e900833e1e9f7b33d0ab54c9e"
MAX_XML = 100 * 1024 * 1024
MAX_ISSUES = 100
MAX_ELEMENTS = 50_000
MAX_SVRL = 16 * 1024 * 1024
SVRL = "{http://purl.oclc.org/dsdl/svrl}"
UBL = "urn:oasis:names:specification:ubl:schema:xsd:"
DOCUMENTS = {f"{{{UBL}{kind}-2}}{kind}": kind for kind in ("Invoice", "CreditNote")}


class Rules:
    def __init__(self):
        self.root = Path(os.environ.get("KOMPRESS_PEPPOL_RULES", Path(__file__).resolve().with_name("rules")))
        if not self.root.is_absolute():
            raise ValueError("Invalid rules directory")
        manifest = (self.root / "peppol-rules.json").read_bytes().replace(b"\r\n", b"\n")
        if hashlib.sha256(manifest).hexdigest() != MANIFEST_SHA256:
            raise ValueError("Unexpected validation manifest")
        self.sources = json.loads(manifest)

    def read(self, name):
        expected = self.sources[name]["sha256"]
        with (self.root / name).open("rb") as stream:
            data = stream.read(64 * 1024 * 1024)
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError("Unexpected validation asset")
        return data


class SchemaResolver(etree.Resolver):
    """Only allow imports from the verified OASIS runtime schema set."""

    def __init__(self, archive):
        self.archive = archive

    def resolve(self, url, public_id, context):
        if not re.fullmatch(r"(?:file://)?/xsdrt/common/[-\w.]+\.xsd", url):
            raise OSError("Unrecognized schema import")
        name = url.removeprefix("file://").lstrip("/")
        return self.resolve_string(self.archive.read(name), context, base_url="file:///" + name)


def schema(rules, kind):
    with ZipFile(io.BytesIO(rules.read("UBL-2.1.zip"))) as archive:
        parser = etree.XMLParser(no_network=True, resolve_entities=False)
        parser.resolvers.add(SchemaResolver(archive))
        name = f"xsdrt/maindoc/UBL-{kind}-2.1.xsd"
        root = etree.fromstring(archive.read(name), parser, base_url="file:///" + name)
        return etree.XMLSchema(root)


def issue(layer, severity, rule_id, location, message):
    def limited(text):
        return " ".join(text.split()).encode()[:512].decode("utf-8", "ignore")

    if not rule_id.strip() or len(rule_id) > 128 or not message.strip():
        raise ValueError("Incomplete diagnostic")
    return dict(layer=layer, severity=severity, rule_id=rule_id,
                location=limited(location), message=limited(message))


def findings(layer, svrl):
    if len(svrl) > MAX_SVRL:
        yield issue(layer, "error", "REPORT-LIMIT", "/", "Validation report exceeded the safety limit.")
        return
    report = etree.fromstring(svrl.encode(), etree.XMLParser(no_network=True, resolve_entities=False))
    if (report.tag != SVRL + "schematron-output" or report.get("phase") != "#ALL"
            or report.find(SVRL + "fired-rule") is None
            or report.find(SVRL + "error") is not None
            or report.find(SVRL + "skipped-assert") is not None):
        raise ValueError("Incomplete validation")
    for failure in report.iter(SVRL + "failed-assert"):
        severity = {"fatal": "error", "warning": "warning"}[failure.attrib["flag"]]
        message = "".join(failure.find(SVRL + "text").itertext())
        # SchXslt uses fn:path(), with a full namespace URI on every component.
        location = re.sub(r"Q\{urn:oasis:names:specification:ubl:schema:xsd:[^}]+\}", "",
                          failure.get("location", ""))
        yield issue(layer, severity, failure.attrib["id"], location, message)


def schematron(rules, version, xml):
    with ZipFile(io.BytesIO(rules.read("SchXslt2-1.11.4.jar"))) as jar:
        transpiler = jar.read("content/transpile.xsl").decode()
    with PySaxonProcessor(license=False) as processor:
        processor.set_configuration_property("http://saxon.sf.net/feature/allowedProtocols", "#none")
        processor.set_configuration_property("http://saxon.sf.net/feature/allow-external-functions", "false")
        xslt = processor.new_xslt30_processor()
        compiler = xslt.compile_stylesheet(stylesheet_text=transpiler)
        document = processor.parse_xml(xml_text=xml)
        for layer in ("en16931", "peppol"):
            source = rules.read(f"{version}-{layer}.sch").decode()
            stylesheet = compiler.transform_to_string(xdm_node=processor.parse_xml(xml_text=source))
            executable = xslt.compile_stylesheet(stylesheet_text=stylesheet)
            yield from findings(layer, executable.transform_to_string(xdm_node=document))


def validate(xml, version):
    if version not in ("3.0.22", "3.1.0") or len(xml) > MAX_XML:
        raise ValueError("Unsupported validation request")
    rules = Rules()
    try:
        # The server sends UTF-8. Exclude all DTDs before the second XML parser.
        parser = etree.XMLPullParser(events=("start",), encoding="UTF-8", no_network=True,
                                     load_dtd=False, resolve_entities=False)
        elements = 0
        for offset in range(0, len(xml), 65536):
            parser.feed(xml[offset:offset + 65536])
            elements += sum(1 for _ in parser.read_events())
            if elements > MAX_ELEMENTS:
                return [issue("xsd", "error", "XML-LIMIT", "/", "Too many elements for local validation.")]
        document = parser.close()
    except etree.XMLSyntaxError as exc:
        if exc.code == 114:  # libxml2 XML_ERR_RESOURCE_LIMIT
            return [issue("xsd", "error", "XML-LIMIT", f"line {exc.lineno}", "XML parser safety limit exceeded.")]
        return [issue("xsd", "error", "XML", f"line {exc.lineno}", "Invalid XML.")]
    if document.getroottree().docinfo.doctype:
        return [issue("xsd", "error", "XML-DTD", "/", "Document types are prohibited.")]
    if document.tag not in DOCUMENTS:
        return [issue("xsd", "error", "UBL-ROOT", "/", "Expected a UBL Invoice or CreditNote.")]
    validator = schema(rules, DOCUMENTS[document.tag])
    if not validator.validate(document):
        errors = [issue("xsd", "error", entry.type_name, entry.path or f"line {entry.line}", entry.message)
                  for entry in validator.error_log[:MAX_ISSUES]]
        if not errors:
            raise ValueError("Missing validation diagnostics")
        return errors
    # Serialize only the parsed document element, excluding all processing
    # instructions outside the root and any transport encoding declaration.
    content = etree.tostring(document, encoding="unicode")
    del document, validator
    errors, warnings = [], []
    for finding in schematron(rules, version, content):
        bucket = errors if finding["severity"] == "error" else warnings
        if len(bucket) < MAX_ISSUES:
            bucket.append(finding)
    return (errors + warnings)[:MAX_ISSUES]


if __name__ == "__main__":
    try:
        version, = sys.argv[1:]
        issues = validate(sys.stdin.buffer.read(MAX_XML + 1), version)
        sys.stdout.buffer.write(json.dumps(dict(version=version, issues=issues), ensure_ascii=False).encode())
    except Exception:
        # Native parser errors may contain invoice data. No partial success or
        # exception text may reach the caller on processor or asset failure.
        sys.exit(1)
