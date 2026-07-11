# Money: Legal Compliance & Calculation Rules for Accounting/ERP Software
## Slovakia · Czech Republic · EU

> **Status:** Researched and compiled on 2026-07-11. Every statement carries a source.
> **Disclaimer:** This is engineering research, not legal advice. Laws cited were verified
> against public sources on the date above; verify against the current wording
> ([slov-lex.sk](https://www.slov-lex.sk), [zakonyprolidi.cz](https://www.zakonyprolidi.cz))
> before relying on a specific paragraph, and have a local tax advisor review the final design.

---

## Table of contents

1. [Universal principles (apply everywhere)](#1-universal-principles)
2. [EU layer (the framework both countries sit in)](#2-eu-layer)
3. [Slovakia (EUR)](#3-slovakia-eur)
4. [Czech Republic (CZK)](#4-czech-republic-czk)
5. [Numeric representation — how to store and compute money](#5-numeric-representation)
6. [System design: a jurisdiction-extensible money engine](#6-system-design)
7. [Things you didn't ask about but must handle](#7-things-you-didnt-ask-about)
8. [Compliance checklist](#8-compliance-checklist)
9. [Full source list](#9-full-source-list)

---

## 1. Universal principles

These hold across both jurisdictions and should be axioms of your money engine.

**P1 — Rounding is a legal operation, not a display operation.**
Each jurisdiction prescribes *when* an amount may be rounded, *to what granularity*, *by which
method*, and *what happens to the difference*. The rounding step must be an explicit, auditable
event in the calculation pipeline — never a side effect of formatting.
*Source: the specific statutes cited throughout sections 3–4 (e.g. Slovak Income Tax Act § 47,
Czech Tax Procedure Code § 146) each define rounding as a prescribed procedural step.*

**P2 — Never round in stages.**
Both countries explicitly prohibit successive/multi-stage rounding of tax quantities:
- Czech Tax Procedure Code (zákon č. 280/2009 Sb., daňový řád) § 146: calculations using rates,
  coefficients and indicators are done to **2 decimal places**, and "postupné zaokrouhlování ve
  dvou nebo více stupních je nepřípustné" (successive rounding in two or more stages is
  inadmissible). — [§ 146 daňový řád](https://www.kurzy.cz/zakony/280-2009-danovy-rad/paragraf-146/), [zakonyprolidi.cz](https://www.zakonyprolidi.cz/cs/2009-280)
- Slovak Income Tax Act (zákon č. 595/2003 Z. z.) § 47: since 1 Jan 2020 all tax quantities round
  **mathematically to 2 decimal places (eurocents)** and multi-stage rounding is likewise not
  permitted. — [podnikam.sk on the 2020 amendment](https://podnikam.sk/zmeny-v-zakone-o-dani-z-prijmov-od-1-1-2020/), [autora.sk § 47 commentary](https://www.autora.sk/%C2%A747-zaokruhlovanie-komentar-k-dani-z-prijmov/)

Engine consequence: compute at full precision, round **exactly once** at each legally defined
boundary (line, document, return), and never feed an already-rounded intermediate into another
rounding step.

**P3 — The rounded value is the value.**
If a rounded figure appears on a legal document (invoice, receipt, tax return), all downstream
totals must be computed from that rounded figure, not from the hidden full-precision value —
otherwise displayed lines won't sum to displayed totals. This is the classic spreadsheet bug:
the cell shows a rounded number but formulas use full precision.
*Source: [LegalClarity — Rounding in Accounting](https://legalclarity.org/rounding-in-accounting-methods-and-best-practices/).*

**P4 — Rounding differences are real ledger entries.**
When a legal rounding step creates a difference (e.g. cash rounding to 5 cents in SK, rounding to
whole CZK in CZ), the difference must be posted to a dedicated rounding-difference account and, in
defined cases, **excluded from the VAT base** (see §§ 3.3, 4.3). It never silently disappears.

**P5 — Every monetary rule is dated.**
VAT rates changed in SK on 1 Jan 2025 (20% → 23%) and in CZ on 1 Jan 2024 (15%/10% → 12%). Cash
rounding started in SK on 1 Jul 2022. Czech VAT rounding rules changed on 1 Apr/1 Oct 2019.
The engine must select rules by the **tax point date** (dátum daňovej povinnosti / DUZP), not by
the current date or the posting date.
*Sources: [EY — Slovakia VAT rise](https://www.ey.com/en_gl/technical/tax-alerts/slovakia-increases-vat-rate), [KPMG — Czech rounding amendment](https://danovky.cz/en/rounding-after-amendment-to-vat-act), [Crowe — SK cash rounding](https://www.crowe.com/sk/en-us/news/change-in-the-rounding-of-cash-payments).*

---

## 2. EU layer

### 2.1 The VAT Directive leaves rounding to member states

**Statement:** Directive 2006/112/EC — the legal basis of VAT in every member state — contains
**no rounding rules**. The CJEU has confirmed (C-484/06 *Koninklijke Ahold*, C-302/07
*Wetherspoon*) that rounding method and level (per item, per line, per invoice, per return) are
for national law to decide, within the principles of fiscal neutrality and proportionality.
**Source:** [vat-calculator.net — VAT rounding in the EU](https://vat-calculator.net/art/vat-rounding-eu-uk-europe); [Opinion in C-484/06 on EUR-Lex](https://eur-lex.europa.eu/legal-content/EN/TXT/HTML/?uri=CELEX:62006CC0484); [Directive 2006/112/EC](https://eur-lex.europa.eu/eli/dir/2006/112/oj/eng).

**Engine consequence:** rounding policy **must be a per-jurisdiction plug-in**, not a global
constant. This is the single strongest argument for the architecture in section 6.

### 2.2 VAT amount must appear in national currency

**Statement:** Invoice amounts may be expressed in any currency, **but the VAT amount payable must
be expressed in the national currency** of the member state where the tax is due (Article 230,
using the Article 91 conversion mechanism — ECB rate or national rules).
**Source:** [Art. 230 VAT Directive (lexparency)](https://lexparency.org/eu/32006L0112/ART_230/); [VATupdate briefing on Art. 217–240](https://www.vatupdate.com/2025/06/09/briefing-document-eu-vat-directive-2006-112-ec-invoicing/).

**Engine consequence:** an invoice issued in USD by a Czech entity must still carry the VAT amount
in CZK; a Slovak one in EUR. Your invoice model needs a "document currency" *and* a "tax currency"
with a stored conversion rate and rate-date.

### 2.3 Euro conversion regulation — the canonical EU rounding rule

**Statement:** Council Regulation (EC) No 1103/97 defines the EU's default monetary rounding:
round to the nearest cent/sub-unit; an exact half **rounds up** (half-up, not banker's). This is
the rule Slovakia inherited on euro adoption and the general expectation for EUR amounts.
**Source:** [Regulation 1103/97 on EUR-Lex](https://eur-lex.europa.eu/eli/reg/1997/1103/oj/eng); [EUR-Lex summary — conversion rates and rounding rules](https://eur-lex.europa.eu/EN/legal-content/summary/legal-certainty-conversion-rates-and-rounding-rules.html).

**Engine consequence:** the default rounding mode for statutory money in SK/CZ is **HALF_UP**
(arithmetic/mathematical rounding), *not* IEEE-754's default half-to-even. Banker's rounding is
statistically nicer but is **not** what these statutes prescribe — see § 5.3.

### 2.4 ViDA and e-invoicing (this constrains your rounding too)

**Statement:** The EU "VAT in the Digital Age" (ViDA) package makes structured e-invoicing per
EN 16931 mandatory for intra-EU B2B transactions with digital reporting from **1 July 2030**.
Slovakia mandates domestic B2B e-invoicing via Peppol from **1 January 2027** (voluntary from
May 2026, cross-border extension 2030). The Czech Ministry of Finance published its first ViDA
implementation bill in June 2026.
**Source:** [European Commission — ViDA](https://taxation-customs.ec.europa.eu/taxation/vat/vat-digital-age-vida_en); [KPMG — Slovakia e-invoicing 2027](https://kpmg.com/us/en/taxnewsflash/news/2026/05/slovakia-vat-e-invoicing-implementation-2027.html); [VATupdate — Slovakia approves e-invoicing law](https://www.vatupdate.com/2025/12/14/slovakia-approves-e-invoicing-law-mandate-begins-2027-expands-to-cross-border-in-2030/).

**Engine consequence:** EN 16931 has machine-validated arithmetic rules (the BR-CO-* business
rules): document totals **must** equal the sum of line amounts, all totals carry **max 2
decimals**, while unit prices may carry more. If your rounding pipeline doesn't produce
internally consistent documents, e-invoices will be **rejected by schema validation** — rounding
errors stop being a cosmetic issue and become a delivery failure. Design for EN 16931 arithmetic
from day one.

---

## 3. Slovakia (EUR)

### 3.1 VAT rates (since 1 Jan 2025)

**Statement:** Standard rate **23%**, reduced **19%**, second reduced **5%** — changed by the 2024
consolidation package from the previous 20%/10%.
**Source:** [EY — Slovakia increases VAT rate](https://www.ey.com/en_gl/technical/tax-alerts/slovakia-increases-vat-rate); [MFSR — VAT](https://www.mfsr.sk/en/taxes-customs-accounting/indirect-taxes/vat/).

### 3.2 VAT rounding on documents

**Statement:** Under § 26 of the VAT Act (zákon č. 222/2004 Z. z.), the calculated VAT is rounded
**to the nearest eurocent; exactly 0.005 EUR rounds up** (mathematical/half-up rounding to 2
decimal places).
**Source:** [Act 222/2004 in English (MFSR consolidated PDF, wording from 1 Jan 2025)](https://www.mfsr.sk/files/en/taxes-customs-accounting/indirect-taxes/vat/act-222/2004-coll-on-value-added-tax/in-wording-effective-from-1-january-2025/222_2004from01012025_f.pdf); [MFSR — Act 222/2004 page](https://www.mfsr.sk/en/taxes-customs-accounting/indirect-taxes/vat/act-222/2004-coll-on-value-added-tax/).

The law does not force line-level vs. document-level calculation; practice accepts both, but the
chosen level must be consistent and the totals must reconcile (and EN 16931 will require sums to
match — § 2.4).

### 3.3 Cash rounding to 5 cents (since 1 Jul 2022) — the big Slovak specialty

**Statements and sources:**

- **Every cash payment total is rounded to the nearest 5 cents** (mathematical rounding), under an
  amendment to the Prices Act (zákon č. 18/1996 Z. z. o cenách), effective 1 July 2022.
  — [Crowe Slovakia](https://www.crowe.com/sk/en-us/news/change-in-the-rounding-of-cash-payments), [Fiscal Solutions](https://www.fiscal-requirements.com/news/1105)
- Exception: if the total is **under 5 cents**, it rounds **up to 5 cents** (so a payable cash
  amount is never below 0.05 EUR).
  — [Crowe Slovakia](https://www.crowe.com/sk/en-us/news/change-in-the-rounding-of-cash-payments)
- **Card and other non-cash payments are NOT rounded.** Rounding applies only to the portion
  actually paid in cash; with mixed payments the cash part is rounded regardless of payment order.
  — [Financial Administration FAQ on rounding in eKasa (PDF)](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Podnikatelia/eKasa/2021/2021.12.10_Zaokruhl_eKasa_FAQ.pdf)
- **VAT is computed from the amount BEFORE cash rounding.** The 5-cent rounding difference does
  not enter the VAT base and carries no VAT.
  — [Crowe Slovakia](https://www.crowe.com/sk/en-us/news/change-in-the-rounding-of-cash-payments), [VATupdate — Slovakia FAQ on rounding](https://www.vatupdate.com/2022/01/28/slovakia-faq-on-rounding/)
- **The rounding amount is a mandatory item on the cash receipt** (eKasa), under the cash register
  law — zákon č. 289/2008 Z. z.; note that from 1 Jan 2026 this law was replaced by **zákon
  č. 384/2025 Z. z.** on revenue evidence, which carries the receipt-content duties forward.
  — [Financial Administration — eKasa rounding data (PDF)](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Podnikatelia/eKasa/2021/2021.11.19_Zaokruhl_eKasa.pdf), [Podnikajte — receipt content](https://www.podnikajte.sk/ekasa/pokladnicny-doklad-ekasa), [eKasaExpert — 2026 changes / Act 384/2025](https://ekasaexpert.sk/blog/ekasa-2026-zmeny.html)
- 1 and 2 cent coins remain legal tender; the rounding exists to phase them out of circulation.
  — [Fiscal Solutions](https://www.fiscal-requirements.com/news/1105)

**Worked example** (23% VAT): items total 3.67 EUR incl. VAT.
- Card payment: customer pays **3.67**; VAT = 3.67 × 23/123 = 0.6863… → **0.69** (half-up).
- Cash payment: payable rounds to **3.65**; VAT is still computed from **3.67**; the **−0.02** is
  a rounding difference posted outside the VAT base and printed on the receipt.

### 3.4 Foreign currency conversion for VAT

**Statement:** Amounts in foreign currency are converted to EUR using the **ECB or NBS reference
rate of the day preceding** the day the tax liability arises (customs-valuation rates may be
opted for).
**Source:** [Act 222/2004 English consolidated text, § 26(1) (MFSR PDF)](https://www.mfsr.sk/files/en/taxes-customs-accounting/indirect-taxes/vat/act-222/2004-coll-on-value-added-tax/in-wording-effective-from-1-january-2025/222_2004from01012025_f.pdf); [vatcalc — Slovak VAT guide](https://www.vatcalc.com/slovakia/slovak-republic-vat-guide/); rates published at [NBS — ECB reference rates](https://nbs.sk/en/statistics/exchange-rates/ecb-foreign-exchange-reference-rates/).

### 3.5 Income tax and tax administration rounding

**Statement:** Since 1 Jan 2020, § 47 of the Income Tax Act (595/2003 Z. z.) unifies all rounding
of tax quantities to **mathematical rounding to eurocents (2 dp)**, replacing the old mixed scheme
(some items down, some up); multi-stage rounding is prohibited. (Watch for item-specific
directions that survive elsewhere, e.g. amounts in favor of the taxpayer.)
**Source:** [Podnikam.sk — changes from 1.1.2020](https://podnikam.sk/zmeny-v-zakone-o-dani-z-prijmov-od-1-1-2020/); [autora.sk — § 47 commentary](https://www.autora.sk/%C2%A747-zaokruhlovanie-komentar-k-dani-z-prijmov/); [Lewik — § 47](https://www.lewik.org/term/19999/zaokruhlovanie-47-zakon-o-dani-z-prijmov/).

### 3.6 Accounting Act duties relevant to a money engine

**Statement:** Under the Accounting Act (431/2002 Z. z.), receivables, payables, cash, securities
etc. denominated in foreign currency must be recorded **in both EUR and the foreign currency**
(dual-currency bookkeeping), and accounting records must be archived (currently **10 years**);
electronic archiving is permitted if origin authenticity, integrity and legibility are guaranteed.
**Source:** [Act 431/2002 English text (dataguidance PDF)](https://www.dataguidance.com/sites/default/files/in_wording_effective_from_1_january_2005.pdf); [Accace — Accounting in Slovakia](https://www.accace.com/accounting-in-slovakia/); [MFSR — accounting laws](https://www.mfsr.sk/en/taxes-customs-accounting/accounting/laws/).

### 3.7 Cash payment limit

**Statement:** Cash payments above **15,000 EUR** are prohibited for all natural and legal persons
(Act 394/2012 Z. z.; limit unified at 15,000 EUR from 1 July 2023 — before that 5,000 EUR for
businesses). Slovakia also added a **constitutional right to pay in cash** in 2023.
**Source:** [Crowe — legislation changes June/July 2023](https://www.crowe.com/sk/en-us/news/legislation-changes-june-july-2023); [MFSR — restrictions on cash payments](https://www.mfsr.sk/en/finance/financial-market/restrictions-on-cash-payments/); [EVZ — cash limits in Europe](https://www.evz.de/en/topics/banking-finance/cash-payment-limits/); [Cash Essentials — constitutional right](https://cashessentials.org/slovakia-adopts-a-constitutional-right-to-cash/).

**Engine consequence:** warn/block when a cash payment (or a series of related payments) would
exceed the limit.

### 3.8 E-invoicing mandate

**Statement:** Mandatory structured e-invoicing (XML via **Peppol**) for **domestic B2B** from
**1 Jan 2027**, all VAT payers including sole traders, customer consent no longer required;
cross-border from 1 Jul 2030; voluntary phase from May 2026.
**Source:** [KPMG](https://kpmg.com/us/en/taxnewsflash/news/2026/05/slovakia-vat-e-invoicing-implementation-2027.html); [VATupdate](https://www.vatupdate.com/2026/05/14/slovakia-mandates-e-invoicing-for-vat-taxpayers-from-january-2027-under-eu-vida-initiative/); [Tradeshift — SK mandate overview](https://tradeshift.com/resources/compliance/slovakia-b2b-e-invoicing-mandate-2027-tradeshift/).

---

## 4. Czech Republic (CZK)

### 4.1 VAT rates (since 1 Jan 2024)

**Statement:** Standard rate **21%**, single reduced rate **12%** (the former 15% and 10% rates
were merged).
**Source:** [PwC Tax Summaries — Czech Republic](https://taxsummaries.pwc.com/czech-republic/corporate/other-taxes); [Taxually — Czech VAT guide](https://www.taxually.com/manuals/czech-republic).

### 4.2 VAT calculation — § 37 (the 2019 reform is still the governing regime)

**Statements and sources:**

- § 37 allows two equivalent methods: **bottom-up** — VAT = taxable base × rate — or **top-down** —
  base = VAT-inclusive price ÷ (1 + rate/100), i.e. ÷ 1.21 or ÷ 1.12, VAT = gross − base. The
  amendment effective **1 Apr 2019** (mandatory from **1 Oct 2019**) abolished the old rounded
  4-decimal coefficient (e.g. 0.1736), which had produced a systematically different VAT amount.
  Both methods now yield the same result.
  — [KPMG — Rounding after amendment to VAT Act](https://danovky.cz/en/rounding-after-amendment-to-vat-act), [Financial Administration — výpočet DPH a zaokrouhlování od 1.10.2019](https://financnisprava.gov.cz/cs/financni-sprava/novinky/novinky-2019/vypocet-dph-a-zaokrouhlovani-od-1-10-2019), [Money.cz](https://money.cz/dane/zmeny-ve-zpusobu-vypoctu-zaokrouhlovani-dane-pridane-hodnoty-od-1-10-2019/)
- The option to round the VAT amount on a tax document **to whole koruna was abolished**; VAT on
  invoices is stated **to 2 decimal places (haléře)**.
  — [KPMG](https://danovky.cz/en/rounding-after-amendment-to-vat-act), [Vyfakturuj — zaokrouhlování DPH na fakturách](https://www.vyfakturuj.cz/fakturopedie/zaokrouhlovani-dph-na-fakturach/)

### 4.3 Rounding the invoice/receipt total — § 36(5)

**Statements and sources:**

- The **total payable may be rounded to the nearest whole koruna for cash payments**, and the
  rounding difference **does not enter the VAT base** (no VAT is computed on it).
  — [Financial Administration 2019 notice](https://financnisprava.gov.cz/cs/financni-sprava/novinky/novinky-2019/vypocet-dph-a-zaokrouhlovani-od-1-10-2019), [Portál POHODA](https://portal.pohoda.cz/dane-ucetnictvi-mzdy/dph/zaokrouhlovani-dph-po-1-dubnu-2019/)
- **Non-cash (bank/card) payments should not be rounded** — bank amounts can legally carry 2
  decimals (§ 13 of the ČNB Act, zákon č. 6/1993 Sb.). The GFŘ position: if a supplier rounds a
  non-cash total to whole CZK anyway, the difference is treated the same way (outside the VAT
  base) — but the clean practice is not to round non-cash documents at all.
  — [Financial Administration 2019 notice](https://financnisprava.gov.cz/cs/financni-sprava/novinky/novinky-2019/vypocet-dph-a-zaokrouhlovani-od-1-10-2019), [iDoklad — zaokrouhlování faktur](https://www.idoklad.cz/blog/zaokrouhlovani-faktur-jak-na-to-pri-platbe-v-hotovosti-nebo-kartou)
- The 1-koruna rounding difference is booked as **haléřové vyrovnání** (rounding settlement) to a
  rounding-difference expense/revenue account outside the VAT base.
  — [iÚčto — změny v zaokrouhlování DPH](https://www.iucto.cz/ucetni-tipy/dph/zmeny-v-zaokrouhlovani-dph/)

**Worked example** (21% VAT): invoice lines total 1,255.37 CZK incl. VAT.
- Bank transfer: customer pays **1,255.37**; VAT = 1,255.37 − 1,255.37/1.21 = **217.87**.
- Cash: total rounds to **1,255.00**; VAT still computed from 1,255.37; **−0.37** posted as
  haléřové vyrovnání, outside the VAT base.

### 4.4 Foreign currency conversion for VAT — § 4(8)

**Statement:** Foreign-currency amounts convert to CZK using (a) the **ČNB market rate** valid for
the entity on the date the VAT liability arises (accounting entities may use their fixed rate per
the Accounting Act), or (b) the **latest ECB-published rate** (non-EUR currencies triangulated
through EUR). Non-accounting entities must use the daily ČNB rate.
**Source:** [Financial Administration — informace k přepočtu cizí měny](https://financnisprava.gov.cz/cs/dane/dane/dan-z-pridane-hodnoty/informace-stanoviska-a-sdeleni/zaklad-dane/informace-k-prepoctu-cizi-meny-na-ceskou-menu); [Portál POHODA — kurz pro přepočet cizí měny v DPH](https://portal.pohoda.cz/dane-ucetnictvi-mzdy/dph/kurz-pro-prepocet-cizi-meny-v-dph/).

Note the SK/CZ asymmetry: Slovakia uses the rate of the **day preceding** the tax point; Czechia
uses the rate **of** the tax point date. Your FX module needs a per-jurisdiction "rate date rule".

### 4.5 Functional currency in accounting (from 1 Jan 2024)

**Statement:** Czech entities may voluntarily keep their books in **EUR, USD or GBP** if that is
their *functional currency* (amendment to Accounting Act 563/1991 Sb.). But **VAT records and all
tax filings remain in CZK** (as do payroll taxes and social insurance). Switching happens only at
a financial-year boundary and reverting is restricted.
**Source:** [bnt attorneys](https://bnt.eu/czechia-the-functional-currency-in-accounting-rules-as-of-1-january-2024/); [Grant Thornton](https://www.grantthornton.cz/en/news/a-major-change-in-accounting-and-taxation-the-ministry-has-confirmed-the-introduction-of-a-functional-currency-and-the-taxation-of-only-realised-exchange-rate-differences/); [Deloitte dReport](https://www.dreport.cz/en/blog/changes-in-the-czech-accounting-legislation-from-1-january-2024/); [KPMG](https://danovky.cz/en/news/detail/1335).

**Engine consequence:** "accounting currency" ≠ "tax currency" ≠ "document currency" — these are
three independent attributes. A CZ company can book in EUR, invoice in USD, and must still report
VAT in CZK.

### 4.6 Tax administration rounding — § 146 daňový řád

**Statement:** Assessed **tax rounds UP to whole koruna**; **tax advances round up to whole
hundreds of CZK**; interest/penalty computations and rate/coefficient arithmetic run to 2 decimal
places; staged rounding is prohibited.
**Source:** [§ 146 zákona 280/2009 Sb. (kurzy.cz full text)](https://www.kurzy.cz/zakony/280-2009-danovy-rad/paragraf-146/); [zakonyprolidi.cz — daňový řád](https://www.zakonyprolidi.cz/cs/2009-280).

Note the asymmetry with VAT documents: the *return-level* tax rounds up to CZK, while
*document-level* VAT stays at 2 dp. These are different rounding boundaries — model them
separately.

### 4.7 Cash payment limit

**Statement:** Cash payments are capped at **270,000 CZK per day** between the same payer and
recipient (Act 254/2004 Sb., limit reduced from 350,000 on 1 Dec 2014).
**Source:** [Act 254/2004 official English translation (MFČR PDF)](https://www.mfcr.cz/assets/attachments/Zak_2004-254_o-omezeni-plateb-v-hotovosti-anglicky-preklad-k-5-1-2018.pdf); [Nielsen Meinl](http://www.nielsenmeinl.com/en/news/market-news/limits-on-cash-payments-reduced-to-czk-270000.aspx).

### 4.8 Retention & reporting

**Statement:** Czech tax documents (invoices) must be retained **10 years** from the end of the
tax period (§ 35/35a VAT Act); the general tax-assessment window is 3 years extendable to 10.
VAT payers file the **kontrolní hlášení** (control statement) listing individual documents — your
document-level amounts (2 dp CZK) feed it directly, so document VAT and reported VAT must match
to the haléř.
**Source:** [Crowe — documents retention](https://www.crowe.com/cz/news/documents-retention); [Financial Administration — information for VAT payers](https://financnisprava.gov.cz/en/international-tax-affairs/cooperation-and-vat/information/information-relating-to-selected); [Marosa — Czech VAT manual](https://marosavat.com/manual-vat/czech-republic).

Note: the Czech EET (electronic sales records) was **abolished on 1 Jan 2023** — unlike Slovak
eKasa, there is currently no online fiscalization of receipts in CZ, but ViDA implementation is
underway (bill published June 2026). — [VATupdate — CZ ViDA bill](https://www.vatupdate.com/2026/05/29/slovakia-advances-vat-digital-reform-under-eu-vida-initiative/), [gov.cz — VAT rules](https://portal.gov.cz/en/informace/general-rules-and-vat-rates-INF-205).

---

## 5. Numeric representation

### 5.1 Never binary floating point

**Statement:** IEEE-754 `float`/`double` cannot represent 0.1 or 0.01 exactly; accumulation
produces cent-level drift that violates the "documents must sum" rules above. Use exact decimal
arithmetic (or scaled integers) for every monetary value.
**Source:** [Medium — The floating point standard silently breaking financial software](https://medium.com/@sohail_saifii/the-floating-point-standard-thats-silently-breaking-financial-software-7f7e93430dbb); [LegalClarity — Banker's rounding / IEEE defaults](https://legalclarity.org/what-is-bankers-rounding-and-how-does-it-work/).

**Concrete guidance for this stack (Rust + PostgreSQL):**
- PostgreSQL: `NUMERIC(p, s)` — never `real`/`double precision` for money.
- Rust: `rust_decimal::Decimal` (or integer minor units). `rust_decimal` defaults to banker's
  rounding — you must explicitly request `RoundingStrategy::MidpointAwayFromZero` for statutory
  half-up rounding (see 5.3).

### 5.2 Precision tiers

| Quantity | Recommended scale | Why |
|---|---|---|
| Unit prices, FX rates, quantities | 4–6 dp (rates: store as given, ČNB publishes 3 dp for some) | EN 16931 allows >2 dp unit prices; avoids premature rounding (P2) |
| Line amounts, VAT per line/document | exactly 2 dp after the legal rounding step | SK § 26, CZ § 37 — statutory precision |
| Cash payable (SK) | 2 dp, multiple of 0.05 | Prices Act rounding |
| Cash payable (CZ) | 0 dp (whole CZK) | § 36(5) practice |
| CZ assessed tax (returns) | 0 dp, rounded up | § 146 daňový řád |
| Internal intermediate results | full precision, never persisted as "the" value | P2, P3 |

### 5.3 Rounding modes — get this exactly right

**Statement:** The statutory mode in both countries is **arithmetic ("mathematical") rounding**:
<0.5 down, ≥0.5 up — i.e. HALF_UP — for VAT and tax quantities (SK VAT § 26 says 0.005 rounds up;
SK § 47 and CZ § 146 say "mathematically"; Regulation 1103/97 says half rounds up). **Banker's
rounding (half-to-even) — the IEEE-754 and many-language default — is NOT compliant** for these
statutory steps, even though it's better for statistical bias.
**Source:** [MFSR Act 222/2004 text](https://www.mfsr.sk/files/en/taxes-customs-accounting/indirect-taxes/vat/act-222/2004-coll-on-value-added-tax/in-wording-effective-from-1-january-2025/222_2004from01012025_f.pdf); [Regulation 1103/97](https://eur-lex.europa.eu/eli/reg/1997/1103/oj/eng); [LegalClarity — banker's rounding](https://legalclarity.org/what-is-bankers-rounding-and-how-does-it-work/).

Modes your engine needs as first-class citizens:

| Mode | Where the law demands it |
|---|---|
| HALF_UP (mathematical) | SK VAT § 26, SK tax § 47, CZ VAT documents, EUR conversion (1103/97) |
| HALF_UP **to 0.05 step** | SK cash totals (Prices Act 18/1996) |
| CEILING (always up) | CZ assessed tax & advances (§ 146); SK items "in taxpayer's favor" (tax bonus, non-taxable base parts round up) |
| FLOOR (always down) | Some SK payroll/levy items historically; keep available |
| HALF_EVEN | Only for non-statutory internal statistics — never on legal documents |

### 5.4 Line-level vs document-level VAT

**Statement:** Both levels are legal in SK/CZ (national law doesn't force one); they can differ by
up to 1 cent per line in aggregate. Line-level rounding is the safer default because the document
then trivially satisfies "sum of lines = total" (needed for EN 16931 and kontrolní hlášení
consistency); if you round at document level per VAT rate, you must *display* consistently with
that choice.
**Source:** [Dolibarr wiki — VAT rounding rules (line vs global analysis)](https://wiki.dolibarr.org/index.php?title=VAT_setup,_calculation_and_rounding_rules); [vat-calculator.net — EU rounding practices](https://vat-calculator.net/art/vat-rounding-eu-uk-europe).

**Recommendation:** compute **per VAT-rate group at document level** for the legal VAT figure
(this is what tax returns aggregate), *and* keep line VAT as informational values reconciled to
the group total via a largest-remainder distribution — or round per line and let the group total
be the sum. Pick one policy **per jurisdiction pack**, persist which policy produced each
document, and never mix policies within a document.

---

## 6. System design

A money core that supports SK + CZ today and any legislation later. The key insight from § 2.1:
**the EU deliberately does not harmonize rounding**, so every country is a plug-in by design.

### 6.1 Layering

```
┌─────────────────────────────────────────────────────────┐
│  Documents (invoice, receipt, credit note, return)      │
│  – immutable once issued; store every rounded figure    │
├─────────────────────────────────────────────────────────┤
│  Jurisdiction packs (SK, CZ, …)   ← ALL legal knowledge │
│  – tax rate tables (date-ranged)                        │
│  – rounding policies (mode, step, level, boundary)      │
│  – FX rate rules (source, date rule)                    │
│  – cash rules (step, limits, receipt fields)            │
│  – filing precision (return rounding)                   │
├─────────────────────────────────────────────────────────┤
│  Money core (jurisdiction-agnostic)                     │
│  – Money type: (amount: Decimal, currency: ISO 4217)    │
│  – explicit Round(mode, step) operation, logged         │
│  – allocation (largest remainder), no silent rounding   │
└─────────────────────────────────────────────────────────┘
```

### 6.2 The jurisdiction pack — concretely

A pack is data + a few strategy hooks, all **effective-dated**:

```
JurisdictionPack {
  country: "SK",
  tax_currency: EUR,
  vat_rates: [ {rate: 23%, kind: standard, valid: [2025-01-01, ∞)},
               {rate: 20%, kind: standard, valid: [2011-01-01, 2024-12-31]}, … ],
  vat_document_rounding: { mode: HALF_UP, scale: 2, level: PerRateGroup },
  cash_rounding:         { step: 0.05, mode: HALF_UP, min: 0.05,
                           vat_from_unrounded: true, show_on_receipt: true },
  fx_rule:               { source: ECB, date: DayBeforeTaxPoint },
  return_rounding:       { mode: HALF_UP, scale: 2 },          // eurocents
  cash_payment_limit:    { amount: 15000 EUR, scope: PerPayment },
  retention_years: 10,
  e_invoicing: { format: EN16931/Peppol, mandatory_from: 2027-01-01 },
}
```

The CZ pack differs in every field (CZK; 21/12%; document VAT 2 dp; cash step 1.00 CZK with
difference outside VAT base; ČNB rate on tax-point date; returns rounded up to whole CZK; limit
270,000 CZK/day; EET none; ViDA pending). Adding Austria or Poland later = writing a new pack,
zero changes to the core.

### 6.3 Non-negotiable core rules

1. **Tax point date drives everything** — rate selection, FX rate, and which version of the pack
   applies (P5). Never `now()`.
2. **One rounding event per legal boundary**, recorded (input, mode, step, output) so an auditor
   can replay any document (P2, P4).
3. **Rounding differences are ledger lines** with a flag `outside_vat_base: bool` (SK 5-cent
   difference, CZ haléřové vyrovnání both set it true).
4. **Issued documents are frozen**: store the rounded figures, the rate used, the FX rate and its
   date, and the pack version. Recomputing a 2024 invoice with 2025 rules must be impossible.
   (Also required for the 10-year retention obligations, §§ 3.6, 4.8.)
5. **Three currencies per transaction**: document currency, tax currency (Art. 230), accounting/
   functional currency (CZ 2024 reform). Each with its own conversion record.
6. **Allocation, not division**: splitting an amount (installments, discounts across lines,
   document-level VAT distributed to lines) uses a largest-remainder algorithm so parts sum
   exactly to the whole; never round each share independently.
7. **Payment method decides cash rounding at payment time, not invoice time** — the same SK
   invoice paid by card costs 3.67 and in cash 3.65; model rounding as a property of the
   *payment/receipt*, with VAT anchored to the pre-rounding amount.

### 6.4 Database sketch (PostgreSQL)

```sql
-- money always NUMERIC; scale generous internally, statutory at boundaries
amount            NUMERIC(18,6)   -- internal / unit prices
amount_legal      NUMERIC(18,2)   -- after statutory rounding (persisted, authoritative)
-- every legal rounding event
CREATE TABLE rounding_events (
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  document_id   BIGINT NOT NULL,
  boundary      TEXT NOT NULL,        -- 'vat_line' | 'vat_group' | 'cash_total' | 'return'
  mode          TEXT NOT NULL,        -- 'half_up' | 'ceiling' | ...
  step          NUMERIC(10,4) NOT NULL, -- 0.01, 0.05, 1.00, 100.00
  input_amount  NUMERIC(18,6) NOT NULL,
  output_amount NUMERIC(18,2) NOT NULL,
  outside_vat_base BOOLEAN NOT NULL DEFAULT false
);
-- FX conversions frozen per document
fx_rate NUMERIC(18,9), fx_rate_date DATE, fx_source TEXT  -- 'ECB' | 'CNB' | 'NBS'
```

---

## 7. Things you didn't ask about

Discovered during research; each one bites ERP builders who only planned for "VAT rounding".

1. **Credit notes / corrective documents** must reference the original document and reverse using
   the **original document's** rate, FX rate and rounding — not today's. (SK VAT Act §§ 25, 53;
   CZ VAT Act § 42–46 corrective tax documents.) Freeze-and-reference (rule 6.3.4) makes this free.
2. **Advance payments (zálohy/preddavky)**: VAT liability arises on receiving payment; the final
   invoice taxes only the *difference*, and the difference computation must not re-round the
   already-settled advance VAT. This is the single most common rounding-reconciliation bug in
   invoicing systems. — [Financial Administration — přepočet cizí měny (advance handling)](https://financnisprava.gov.cz/cs/dane/dane/dan-z-pridane-hodnoty/informace-stanoviska-a-sdeleni/zaklad-dane/informace-k-prepoctu-cizi-meny-na-ceskou-menu)
3. **Reverse charge** (construction services, intra-EU acquisitions): the *customer* computes the
   VAT — your system must run the same rounding pipeline on purchase documents, not only sales.
4. **Exchange-rate differences** (kurzové rozdíly) at payment and at balance-sheet date are their
   own P&L lines, separate from rounding differences. CZ 2024 reform lets functional-currency
   entities largely eliminate them; SK requires dual-currency records (§ 3.6). Don't conflate the
   two difference types in one account.
5. **Control statements**: CZ kontrolní hlášení and SK kontrolný výkaz report per-document VAT
   figures; mismatches between the invoice and the report (even cents) trigger automated
   cross-checks against the counterparty's filing. Document figures must be the single source of
   truth for the report. — [Financial Administration information for VAT payers](https://financnisprava.gov.cz/en/international-tax-affairs/cooperation-and-vat/information/information-relating-to-selected)
6. **Return-level rounding differs from document-level** (CZ: return rounds up to whole CZK while
   documents keep 2 dp — § 4.6; SK returns stay in eurocents). The tiny difference between "sum of
   document VAT" and "tax paid" is normal and needs its own settlement posting.
7. **Payroll is a separate rounding universe** (net wage, insurance levies, tax advances each have
   item-specific directions, e.g. CZ advances round up to hundreds). If the ERP will ever touch
   payroll, give it its own pack section; don't reuse invoice rules.
8. **Price display law**: SK Prices Act requires the rounding amount printed on receipts (§ 3.3);
   consumer-price display rules require final prices incl. VAT. Receipt layout is a legal surface,
   not just UX.
9. **EN 16931 arithmetic validation** will hard-reject inconsistent documents from 2027 (SK) —
   treat the e-invoice validator as a unit test for your rounding pipeline starting now (§ 2.4).
10. **Historical rates archive**: you must be able to fetch the ECB/NBS/ČNB rate *for an arbitrary
    past date* forever (10-year retention + tax audits). Mirror the rate feeds into your own
    database daily; don't depend on live APIs at document time.
    — [NBS rates](https://nbs.sk/en/statistics/exchange-rates/), ČNB daily fixing.
11. **Cash payment limits** (SK 15,000 EUR; CZ 270,000 CZK/day, *related payments aggregate*) —
    the ERP should aggregate same-day same-counterparty cash movements, not check single payments
    (§§ 3.7, 4.7).
12. **VAT rate transitions**: when rates change (SK just did in 2025), supplies straddling the
    boundary follow the tax point, and credit notes for pre-change invoices use the old rate —
    date-ranged rate tables (6.2) are mandatory, a `current_rate` constant is a latent bug.

---

## 8. Compliance checklist

- [ ] All money in `Decimal`/`NUMERIC`; zero binary floats in any money path
- [ ] Rounding = explicit operation with (mode, step, boundary), logged per document
- [ ] Default statutory mode HALF_UP; HALF_EVEN nowhere near legal documents
- [ ] SK: VAT rounded to eurocent, 0.005 up (§ 26); cash totals to 0.05 step; VAT from
      pre-rounding amount; rounding printed on eKasa receipt
- [ ] CZ: VAT on documents at 2 dp (no whole-CZK VAT); cash totals to whole CZK with difference
      outside VAT base; top-down method uses exact division (no 4-dp coefficient)
- [ ] No multi-stage rounding anywhere (CZ § 146, SK § 47)
- [ ] Tax point date selects: rate, FX rate, jurisdiction-pack version
- [ ] FX: ECB/NBS day-before rule (SK) vs ČNB same-day rule (CZ); rates mirrored locally
- [ ] Document / tax / accounting currency modeled independently (Art. 230; CZ functional currency)
- [ ] Rounding & FX differences are separate ledger accounts; `outside_vat_base` flag
- [ ] Issued documents immutable; corrective documents reference and reuse original parameters
- [ ] Advance-payment VAT settled without re-rounding
- [ ] Largest-remainder allocation for any amount splitting
- [ ] Cash-limit checks aggregate related same-day payments (15k EUR / 270k CZK)
- [ ] 10-year retention with integrity guarantees; rounding events replayable
- [ ] EN 16931 / Peppol arithmetic validation passing (SK mandate 2027-01-01)

---

## 9. Full source list

**EU**
- [Directive 2006/112/EC (VAT Directive) — EUR-Lex](https://eur-lex.europa.eu/eli/dir/2006/112/oj/eng)
- [Art. 230 VAT Directive — VAT in national currency](https://lexparency.org/eu/32006L0112/ART_230/)
- [Council Regulation (EC) 1103/97 — euro rounding rules](https://eur-lex.europa.eu/eli/reg/1997/1103/oj/eng) · [summary](https://eur-lex.europa.eu/EN/legal-content/summary/legal-certainty-conversion-rates-and-rounding-rules.html)
- [CJEU C-484/06 Koninklijke Ahold — AG opinion](https://eur-lex.europa.eu/legal-content/EN/TXT/HTML/?uri=CELEX:62006CC0484)
- [VAT rounding across the EU — vat-calculator.net](https://vat-calculator.net/art/vat-rounding-eu-uk-europe)
- [ViDA — European Commission](https://taxation-customs.ec.europa.eu/taxation/vat/vat-digital-age-vida_en)
- [Explanatory notes on VAT invoicing (Directive 2010/45/EU)](https://taxation-customs.ec.europa.eu/document/download/12dc566c-9f43-49d9-a306-b706879104ba_en)

**Slovakia**
- [Act 222/2004 on VAT, English consolidated text from 1 Jan 2025 (MFSR PDF)](https://www.mfsr.sk/files/en/taxes-customs-accounting/indirect-taxes/vat/act-222/2004-coll-on-value-added-tax/in-wording-effective-from-1-january-2025/222_2004from01012025_f.pdf)
- [Crowe — cash rounding from 1 Jul 2022](https://www.crowe.com/sk/en-us/news/change-in-the-rounding-of-cash-payments)
- [Financial Administration — eKasa rounding FAQ (PDF)](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Podnikatelia/eKasa/2021/2021.12.10_Zaokruhl_eKasa_FAQ.pdf) · [eKasa data after rounding (PDF)](https://www.financnasprava.sk/_img/pfsedit/Dokumenty_PFS/Podnikatelia/eKasa/2021/2021.11.19_Zaokruhl_eKasa.pdf)
- [VATupdate — Slovakia FAQ on rounding](https://www.vatupdate.com/2022/01/28/slovakia-faq-on-rounding/)
- [EY — Slovakia VAT increase 2025](https://www.ey.com/en_gl/technical/tax-alerts/slovakia-increases-vat-rate)
- [Podnikam.sk — Income Tax Act changes 1.1.2020 (§ 47 rounding)](https://podnikam.sk/zmeny-v-zakone-o-dani-z-prijmov-od-1-1-2020/) · [autora.sk § 47 commentary](https://www.autora.sk/%C2%A747-zaokruhlovanie-komentar-k-dani-z-prijmov/)
- [Act 431/2002 on Accounting (English PDF)](https://www.dataguidance.com/sites/default/files/in_wording_effective_from_1_january_2005.pdf) · [Accace — Accounting in Slovakia](https://www.accace.com/accounting-in-slovakia/)
- [Crowe — cash limit 15,000 EUR from 1.7.2023](https://www.crowe.com/sk/en-us/news/legislation-changes-june-july-2023) · [MFSR — cash payment restrictions](https://www.mfsr.sk/en/finance/financial-market/restrictions-on-cash-payments/)
- [KPMG — SK e-invoicing from 2027](https://kpmg.com/us/en/taxnewsflash/news/2026/05/slovakia-vat-e-invoicing-implementation-2027.html) · [VATupdate — mandate details](https://www.vatupdate.com/2025/12/14/slovakia-approves-e-invoicing-law-mandate-begins-2027-expands-to-cross-border-in-2030/)
- [eKasaExpert — Act 384/2025 replacing 289/2008 from 2026](https://ekasaexpert.sk/blog/ekasa-2026-zmeny.html)
- [NBS — ECB reference exchange rates](https://nbs.sk/en/statistics/exchange-rates/ecb-foreign-exchange-reference-rates/)

**Czech Republic**
- [KPMG — rounding after the VAT Act amendment (2019)](https://danovky.cz/en/rounding-after-amendment-to-vat-act)
- [Financial Administration — VAT calculation & rounding from 1.10.2019](https://financnisprava.gov.cz/cs/financni-sprava/novinky/novinky-2019/vypocet-dph-a-zaokrouhlovani-od-1-10-2019)
- [Financial Administration — foreign currency conversion for VAT](https://financnisprava.gov.cz/cs/dane/dane/dan-z-pridane-hodnoty/informace-stanoviska-a-sdeleni/zaklad-dane/informace-k-prepoctu-cizi-meny-na-ceskou-menu)
- [§ 146 daňový řád (280/2009 Sb.) — tax rounding](https://www.kurzy.cz/zakony/280-2009-danovy-rad/paragraf-146/) · [full act](https://www.zakonyprolidi.cz/cs/2009-280)
- [Portál POHODA — DPH rounding after 1.4.2019](https://portal.pohoda.cz/dane-ucetnictvi-mzdy/dph/zaokrouhlovani-dph-po-1-dubnu-2019/) · [FX rate for VAT](https://portal.pohoda.cz/dane-ucetnictvi-mzdy/dph/kurz-pro-prepocet-cizi-meny-v-dph/)
- [iDoklad — invoice rounding cash vs card](https://www.idoklad.cz/blog/zaokrouhlovani-faktur-jak-na-to-pri-platbe-v-hotovosti-nebo-kartou) · [Vyfakturuj — DPH on invoices](https://www.vyfakturuj.cz/fakturopedie/zaokrouhlovani-dph-na-fakturach/) · [iÚčto — haléřové vyrovnání](https://www.iucto.cz/ucetni-tipy/dph/zmeny-v-zaokrouhlovani-dph/)
- [bnt — functional currency from 1.1.2024](https://bnt.eu/czechia-the-functional-currency-in-accounting-rules-as-of-1-january-2024/) · [Grant Thornton](https://www.grantthornton.cz/en/news/a-major-change-in-accounting-and-taxation-the-ministry-has-confirmed-the-introduction-of-a-functional-currency-and-the-taxation-of-only-realised-exchange-rate-differences/) · [Deloitte dReport](https://www.dreport.cz/en/blog/changes-in-the-czech-accounting-legislation-from-1-january-2024/)
- [Act 254/2004 on cash payment restriction (English, MFČR PDF)](https://www.mfcr.cz/assets/attachments/Zak_2004-254_o-omezeni-plateb-v-hotovosti-anglicky-preklad-k-5-1-2018.pdf)
- [Crowe — document retention CZ](https://www.crowe.com/cz/news/documents-retention) · [Marosa — CZ VAT manual](https://marosavat.com/manual-vat/czech-republic)
- [PwC Tax Summaries — CZ](https://taxsummaries.pwc.com/czech-republic/corporate/other-taxes)

**Engineering practice**
- [LegalClarity — Rounding in accounting](https://legalclarity.org/rounding-in-accounting-methods-and-best-practices/) · [Banker's rounding](https://legalclarity.org/what-is-bankers-rounding-and-how-does-it-work/)
- [Dolibarr wiki — VAT rounding line vs invoice level](https://wiki.dolibarr.org/index.php?title=VAT_setup,_calculation_and_rounding_rules)
- [Floating point breaking financial software](https://medium.com/@sohail_saifii/the-floating-point-standard-thats-silently-breaking-financial-software-7f7e93430dbb)
