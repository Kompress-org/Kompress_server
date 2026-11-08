# Blueprint cannot enable modules for global

Severity: **10/10**. A blueprint that creates a global table needing a module cannot be imported into a fresh server: its module list only reaches the target profile, never the global scope.

Where: `src/table_definition/operations/copy_profile/portable.rs:1402–1414` turns `blueprint.modules` into enable operations for the target profile only, and `portable.rs:1865–1895` applies them to that profile. Global tables are checked against the global scope's own modules (`portable.rs:1437–1438`), which the blueprint has no way to change. Enabling the same modules on the profile does not help: the profile's `company_directory` then collides with a visible global one (`src/catalog/module_tables/registration.rs:222–234`, "Declared table conflicts with a visible table"), and a global table may not link to a profile table anyway.

Reproduce: on a server with no modules enabled, import a blueprint whose global `adresar` has `Firma link(company_directory)`, with `modules: ["company_directory", "companies", "companies_sk_cz"]`. The plan enables them on the new profile only; the import fails with "Blueprint reference to unresolved global table 'company_directory'". Enabling the modules for global first and importing again fails with "Declared table conflicts with a visible table". The blueprint should be importable on its own.

Related: the import's table lookup never includes global module tables (`portable.rs:1882–1909` adds only the target profile's module tables), so a global table linking to `company_directory` fails even when the module is already on for global.

Reproduced at runtime on `a4e8ec22` with `profile_export1/rok_2017_prod1/rok_2017_prod1.komp-ac-profile.json`.
