# Optional local Peppol checks

Kompress can run a trusted program on the server before contacting a digital
postman. A local finding gives the reviewer an early chance to fix an invoice.
It cannot approve or block issuance, send a document, or override the built-in
calculation and routing rules. A [provider check](einvoicing_providers.md)
is still required before sending a Peppol document.

The [server integration](../src/modules/einvoicing/local_validation/) manages
validator settings, tests programs and records reports. The optional
`kompress-peppol-check` executable has its own Cargo workspace under
`peppol-validator/` in the Kompress repository.

## Configuration

Set `KOMPRESS_PEPPOL_VALIDATORS` in the server environment to the absolute
paths of the primary validator and any backups, in order. Separate paths
with the system path separator (`:` on Unix, `;` on Windows). Leave it
unset to disable all local checks. An example for Linux follows.

```sh
export KOMPRESS_PEPPOL_VALIDATORS=/opt/kompress/bin/kompress-peppol-check:/opt/other/bin/alternate-check
```

Install each helper with its dependencies in a location only an administrator
can modify. The server starts the executable directly in its parent directory
with a cleared environment, pipes the XML to it, and discards stderr. A helper
runs with the service account's permissions and sees full invoice data. Use
only vetted offline programs. Configure network and filesystem isolation at
the OS level if required.

Restart the server after changing the environment. The server ignores relative
and repeated paths. Administrators see the executable filenames. Distinct names
are easiest to identify. If two programs share a filename, the panel adds a short
identifier derived from the path.

## Set up and test in Kompress

1. As an admin or superadmin, open **Admin → Invoice validation**. Refresh
   the list after restarting the server. An available file still needs a test.
2. Choose **Test all** or **Test** on one program, including any backup.
   Testing works even with local checks disabled. Each program receives only
   a [synthetic invoice](../src/modules/einvoicing/local_validation/validator_sample.xml)
   and a copy without its buyer reference. It must return
   no issues for the first and the Peppol error `PEPPOL-EN16931-R003` for the
   second. The test never contacts a postman or uses a customer invoice.
   A pass applies to the current rules release. Retest after changing the
   program or rules.
3. Select the primary and any backups in the order to try. Enable local checks
   and save. Changes apply across the active database and survive restarts.
   If someone else saved or the host list changed, reload before saving again.

Until the first save, the panel uses the server defaults. Supplying the
environment variable enables its programs in the listed order. Save even an
unchanged selection to keep future host additions disabled until you select
them. Once saved, only selected paths still in the host list can receive
invoices. Disabling checks retains the saved order. If the server cannot
read the selection, it skips local diagnostics.

The server tries the next selected program after a launch
error, a crash, a timeout, a nonzero exit, or a stale, oversized or malformed
report. The first complete current report ends the search, even if it reports
errors. Each program gets up to 5 seconds within a 15 second total budget.
Two checks can run concurrently. When capacity is exhausted or no program
finishes successfully, the report is absent. Only a completed check with
an empty list of issues means no findings.

## When the helper runs

- `CheckDocument` checks the current XML locally for SAPI-SK, iPoštár and
  documents declaring Peppol Billing on an HTTP channel. Other XML formats keep their
  existing checks.
- Finalizing an invoice may record a new local report bound to the exact XML
  digest. The server releases its database connection before running the
  helper. It then locks and rechecks the draft, sources, channel and rules.
  It stores a report only for the same reviewed XML bytes and current Peppol
  release. The report stays outside the review digest so a changed helper or
  rule release cannot invalidate the approval of unchanged XML. Later checks
  return the original issue report and current advice separately.
- `GetReceivedDocument` checks the original XML after the server verifies its
  stored invoice review. The result appears only on that detail response.
  Receiving, acknowledging, rechecking, deciding and posting use the existing
  review history and calculations without invoking a helper.

## Executable protocol

Run one check per process. Kompress passes the Peppol release as the only
argument and writes UTF-8 XML to stdin through EOF, up to 100 MiB. The
[release schedule](https://docs.peppol.eu/poacc/billing/3.0/2026-Q4/release-notes/)
selects `3.0.22` until 22 February 2027 at midnight in Bratislava and `3.1.0`
from then on. Use the specified release for this check, regardless of the
document date.

Exit zero and write one UTF-8 JSON object to stdout for a completed run,
including a run that found errors. Exit nonzero if the check cannot run.
The report must fit within 512 KiB. An example report follows.

```json
{
  "version": "3.0.22",
  "issues": [{
    "layer": "en16931",
    "severity": "error",
    "rule_id": "BR-CL-23",
    "location": "/Invoice/InvoiceLine/InvoicedQuantity",
    "message": "Invalid unit code."
  }]
}
```

Use exactly these fields and the requested version. Layers are `xsd`,
`en16931` and `peppol`. Severities are `error` and `warning`. Return at most
100 issues. Each must include a nonblank rule ID (up to 128 characters),
location (up to 512 characters) and nonblank message (up to 512 characters).
NUL characters are prohibited. Keep credentials and unrelated invoice content
out of diagnostics.
