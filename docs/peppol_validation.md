# Local Peppol checks

Local validation is optional for outgoing Peppol Billing invoices and credit notes.
If you enable it, **Check** runs the validator before locking the draft. Errors
in a current report keep the draft editable. Warnings allow the lock. If the
validator cannot return a usable report, **Check** warns you and continues.
With local checks off or no validator selected, it continues silently.

Self-Billing skips the local check. **Send** always requires
[validation by the digital postman](einvoicing_providers.md#provider-validation-before-sending).

The [server integration](../src/modules/einvoicing/local_validation/) manages
validator settings, tests programs and returns reports. The
`kompress-peppol-check` executable has its own Cargo workspace under
`peppol-validator/` in the Kompress repository.

## Configuration

Set `KOMPRESS_PEPPOL_VALIDATORS` in the server environment to the absolute
paths of the primary validator and any backups, in order. Separate paths
with the system path separator (`:` on Unix, `;` on Windows). Leave it
unset to skip local validation. You can still check, lock and send invoices.
An example for Linux follows.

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
read the selection, no local report is available.

The server tries the next selected program after a launch
error, a crash, a timeout, a nonzero exit, or a stale, oversized or malformed
report. The first complete current report ends the search, even if it reports
errors. Each program gets up to 5 seconds within a 15 second total budget.
Two checks can run concurrently. When capacity is exhausted or no program
finishes successfully, the report is absent. Only a completed check with
an empty list of issues means no findings.

## When the helper runs

- `CheckDocument` returns the report for the current XML without storing it.
  Fix any reported errors and run **Check** again. An error leaves an
  existing lock or seal in place. If the validator was unavailable, you
  can continue to **Send** or test the configured programs under
  **Admin → Invoice validation** and repeat **Check**.
- **Send** does not rerun the local validator. It submits the checked XML to
  the digital postman for validation before delivery.
- Receiving invoices and retrieving their original XML do not require a
  local validator.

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
