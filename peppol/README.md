# Offline Peppol validation

Install the helper on the **server** before issuing, sending or receiving Peppol invoices.
It validates UTF-8 UBL 2.1 Invoice and CreditNote documents locally, without sending invoice
data anywhere. It does not validate network envelopes or confirm delivery.

## Installation

The default x86_64 Linux Nix development shell supplies the pinned rules and a
Python interpreter with lxml and SaxonC-HE. Nixpkgs marks the prebuilt SaxonC-HE
wheel unfree. The shell's exception is limited to this package in the validation
interpreter. For release builds, also install this directory next to the server
executable or point `KOMPRESS_PEPPOL_DIR` at its absolute path.

For a conventional installation, copy this directory into its final location
and use a Python installation with wheels available for the pinned packages
(for example CPython 3.11 on glibc Linux x86_64). Run the following in that
directory with the matching workspace manifest available.

```sh
python3 -m venv .venv
.venv/bin/python -m pip install --only-binary=:all: -r requirements.txt
.venv/bin/python prepare.py --manifest /path/to/Kompress/packaging/peppol-rules.json
```

The manifest argument defaults to the workspace path in a full checkout.
The installer downloads the six pinned inputs over HTTPS and verifies SHA-256
before installing them under `rules/`. Keep the script, rules and interpreter
read-only for the service user. For an offline host, provision the rules on a
connected machine and transfer the directory together with its manifest.
Provision the Python dependencies separately for the destination platform.
A static server executable alone does not include this runtime.

All overrides must be absolute paths.

| Variable | Meaning and default |
| --- | --- |
| `KOMPRESS_PEPPOL_DIR` | Directory containing `validate.py`. Defaults to `peppol/` beside the server executable, with a source-tree fallback in debug builds. |
| `KOMPRESS_PEPPOL_PYTHON` | Interpreter with both packages installed. Defaults to `.venv/bin/python` or `.venv/Scripts/python.exe` under the helper directory. |
| `KOMPRESS_PEPPOL_RULES` | Directory containing `peppol-rules.json` and its six assets. Defaults to `rules/` under the helper directory. |

The server clears the child environment and uses isolated mode. The interpreter
must work without `PYTHONPATH` or custom library search paths. For a manual smoke
test with non-sensitive sample data, run
`.venv/bin/python -I validate.py 3.0.22 < sample.xml`.
An exit code of zero means that the JSON report is available. Any error in its
issues blocks the invoice. An interpreter, checksum or transformation failure
exits unsuccessfully and cannot count as a pass.

## Rule provenance and updates

The workspace manifest pins each download URL and SHA-256. The helper also pins
the manifest digest and verifies every asset it uses, including the compiler,
before interpreting it. No mutable "latest" rules are loaded.

| Peppol release | EN 16931 UBL | Start of use in Kompress |
| --- | --- | --- |
| [3.0.22](https://github.com/OpenPEPPOL/peppol-bis-invoice-3/tree/3.0.22/rules/sch) | 1.3.16 | Initial rules |
| [3.1.0](https://github.com/OpenPEPPOL/peppol-bis-invoice-3/tree/3.1.0/rules/sch) | 1.3.17 | 22 February 2027, Europe/Bratislava |

Use the [OpenPeppol release notes](https://docs.peppol.eu/poacc/billing/3.0/2026-Q4/release-notes/)
for the effective date. Slovak SK-R-001 through SK-R-007 remain warnings in
3.1.0. A future release that makes them fatal needs its own pinned artifacts
and switch date. Never change the meaning of an existing release identifier.

The validator reads the two runtime document schemas and their common imports
directly from the [OASIS UBL 2.1](https://docs.oasis-open.org/ubl/os-UBL-2.1/UBL-2.1.html)
archive, preserving the OASIS and third-party notices. It uses
[SchXslt2](https://repo.maven.apache.org/maven2/name/dmaus/schxslt/schxslt2/1.11.4/)
by David Maus (MIT, notice in `content/transpile.xsl`) to compile the pinned
Schematrons in memory. All patterns run. OpenPeppol AISBL and CEN retain their
rights in the supplied material. The CEN Schematrons carry the
[EUPL 1.2](https://github.com/ConnectingEurope/eInvoicing-EN16931/blob/validation-1.3.17/LICENSE.txt)
notice. Upstream resources are fetched from their publishers during installation.

For a new release, add the two UBL Schematrons from the selected upstream commit
to the manifest. Review their licenses, checksums, effective date and severity
changes. Update the manifest SHA-256 (LF line endings), allowed versions and
server release selection together. Run `test_validate.py` from the server source
checkout with the provisioned interpreter and newly prepared rules.

To test the installer from a full checkout, run this opt-in test from
`server/peppol`. It downloads the pinned assets into a temporary directory
and validates a sample invoice against both releases.

```sh
PEPPOL_TEST_MANIFEST=../../packaging/peppol-rules.json .venv/bin/python test_validate.py PeppolTests.test_install_from_publishers
```

## Limits

The server permits two helper processes and imposes a 30-second deadline.
A request is limited to 100 MiB and 50,000 elements. The parser's standard
text-node and nesting limits still apply. The validator rejects DTDs, disables
external access, caps each serialized Schematron report at 16 Mi characters and
returns at most 100 diagnostics, prioritizing errors across both layers.
A safety limit blocks validation even when the XML might otherwise conform.
