"""Artifact-free checks for the platform boundaries migrated to capabilities."""

from pathlib import Path
import re
import unittest


SOURCE = Path(__file__).resolve().parents[2] / "src"
DOMAIN_IMPORT = re.compile(r"\b(?:crate|super)::(?:accounting|exchange_rates)::")
DOMAIN_STORAGE = re.compile(r"\b(?:table_accounting_definitions|profile_account_definitions)\b")


class CapabilityBoundaries(unittest.TestCase):
    def test_capability_and_blueprint_dispatch_use_unboxed_static_calls(self):
        paths = [str(path.relative_to(SOURCE)) for path in (SOURCE / "capabilities").rglob("*.rs")]
        paths += [
            "modules/accounting/capability.rs", "modules/accounting/blueprint.rs",
            "modules/accounting/value_binding.rs", "modules/accounting/index_projection.rs", "modules/accounting/public_projection.rs",
            "modules/exchange_rates/application/capability.rs", "modules/exchange_rates/application/blueprint.rs",
        ]
        for relative in paths:
            with self.subTest(source=relative):
                source = (SOURCE / relative).read_text()
                self.assertNotRegex(source, r"\bdyn\s+(?:[\w:]+::)?(?:Capability|ProfileBlueprint|ValueBinding|IndexProjection|PublicProjection)\b")
                self.assertNotIn("Box::pin", source)
                self.assertNotIn("HookFuture", source)
                self.assertNotRegex(source, r"\bimpl\s+(?:[\w:]+::)?Future\b")
        registry = (SOURCE / "capabilities/runtime/registry.rs").read_text()
        dispatch = (SOURCE / "capabilities/runtime/dispatch.rs").read_text()
        self.assertIn("entries: Vec<super::Module>", registry)
        self.assertNotIn("first:", registry)
        self.assertNotIn("second:", registry)
        for variant in ["Accounting", "ExchangeRates", "DocumentsTypst", "DocumentsText"]:
            self.assertIn("Self::" + variant + "(module)", dispatch)
        # Every trait hook needs an explicit forwarding method; no wildcard dispatch.
        contracts = [
            ("capability", "Capability", ["dispatch", "state"]),
            ("blueprint", "ProfileBlueprint", ["blueprints"]),
            ("bindings", "ValueBinding", ["bindings"]),
        ]
        for relative, trait, implementations in contracts:
            source = (SOURCE / ("capabilities/contracts/" + relative + ".rs")).read_text()
            contract = source.split("trait " + trait + " {", 1)[1].split("\n}\n", 1)[0]
            implementation = "\n".join(
                (SOURCE / ("capabilities/runtime/" + name + ".rs")).read_text()
                for name in implementations
            )
            for name in re.findall(r"\bfn (\w+)", contract):
                self.assertRegex(implementation, r"\bfn " + name + r"\b")
            self.assertNotRegex(implementation, r"\b_\s*=>")

    def test_contracts_do_not_depend_on_runtime_or_domain_implementations(self):
        for path in (SOURCE / "capabilities/contracts").glob("*.rs"):
            with self.subTest(source=path.name):
                source = re.sub(r"(?m)^\s*//.*$", "", path.read_text())
                self.assertNotRegex(source, r"\b(?:crate::)?capabilities::(?!contracts\b)")
                self.assertNotRegex(source, r"\b(?:crate::modules|runtime|super::super)::")
                self.assertNotRegex(source, r"\b(?:CapabilityRegistry|ModuleRowOptions|ModuleIndexProjection|ModulePublicProjection)\b")

    def test_exchange_rate_rules_do_not_depend_on_application_or_ecb(self):
        for path in (SOURCE / "modules/exchange_rates/rates").glob("*.rs"):
            with self.subTest(source=path.name):
                source = re.sub(r"(?m)^\s*//.*$", "", path.read_text())
                self.assertNotRegex(source, r"\b(?:application|ecb)::")
                self.assertNotIn("crate::capabilities::", source)


    def test_domain_imports_are_limited_to_modules_and_explicit_api_composition(self):
        composition = {
            "app/bootstrap.rs",
            "app/exchange_rate_sources.rs",
            "capabilities/runtime/builtins.rs",
            "capabilities/runtime/dispatch.rs",
            "capabilities/runtime/bindings.rs",
            "capabilities/runtime/blueprints.rs",
            "capabilities/runtime/projections.rs",
            "capabilities/runtime/state.rs",
            "capabilities/runtime/conversion.rs",
            "dump/grpc.rs",
            "tables_data/grpc.rs",
            "tables_data/operations/mod.rs",
            "table_definition/operations/mod.rs",
        }
        for path in SOURCE.rglob("*.rs"):
            relative = path.relative_to(SOURCE)
            if relative.parts[0] in {"accounting", "exchange_rates", "migrations"} or relative.as_posix() in composition:
                continue
            source = path.read_text().split("\n#[cfg(test)]\nmod tests", 1)[0]
            source = re.sub(r"(?m)^\s*//.*$", "", source)
            with self.subTest(source=relative.as_posix()):
                self.assertIsNone(DOMAIN_IMPORT.search(source))

    def test_dispatcher_only_names_domains_in_composition_root(self):
        for path in (SOURCE / "capabilities").rglob("*.rs"):
            if path.name.endswith("tests.rs") or path.relative_to(SOURCE / "capabilities").as_posix() in {
                "runtime/builtins.rs", "runtime/dispatch.rs", "runtime/bindings.rs",
                "runtime/blueprints.rs", "runtime/projections.rs", "runtime/state.rs", "runtime/conversion.rs",
            }:
                continue
            with self.subTest(source=path.name):
                source = path.read_text().split("\n#[cfg(test)]\nmod tests", 1)[0]
                self.assertIsNone(DOMAIN_IMPORT.search(source))
                self.assertIsNone(DOMAIN_STORAGE.search(source))

    def test_migrated_record_boundaries_do_not_access_accounting_internals(self):
        paths = [
            "tables_data/operations/post_table_data.rs",
            "tables_data/operations/put_table_data.rs",
            "tables_data/operations/delete_table_data.rs",
            "tables_data/operations/get_table_data.rs",
            "tables_data/import/staging.rs",
            "table_script/operations/hydrate.rs",
            "search/fulltext/grpc.rs",
        ]
        for relative in paths:
            with self.subTest(source=relative):
                source = (SOURCE / relative).read_text()
                self.assertIsNone(DOMAIN_IMPORT.search(source))
                self.assertIsNone(DOMAIN_STORAGE.search(source))
                self.assertNotIn("tables_data::account_binding", source)

    def test_search_pipelines_do_not_own_accounting_rules(self):
        for relative in ["search/fulltext/indexer.rs", "search/structured/grpc.rs", "auth/rbac/guard.rs"]:
            with self.subTest(source=relative):
                source = (SOURCE / relative).read_text().split("\n#[cfg(test)]\nmod tests {", 1)[0]
                self.assertIsNone(DOMAIN_IMPORT.search(source))
                self.assertIsNone(DOMAIN_STORAGE.search(source))
                self.assertNotIn('"ledger_accounts"', source)

    def test_metadata_and_system_table_guards_do_not_own_accounting_rules(self):
        for relative in ["table_structure/query.rs", "catalog/system_table.rs", "table_script/operations/post.rs", "table_definition/operations/get_profile_details.rs", "table_definition/operations/create_invoice_template_table.rs", "table_definition/operations/set_table_indexes.rs"]:
            with self.subTest(source=relative):
                source = (SOURCE / relative).read_text().split("\n#[cfg(test)]\nmod tests {", 1)[0]
                self.assertIsNone(DOMAIN_IMPORT.search(source))
                self.assertIsNone(DOMAIN_STORAGE.search(source))
                self.assertNotIn('"ledger_accounts"', source)

    def test_profile_lifecycle_and_copy_dispatch_do_not_own_accounting_storage(self):
        for relative in ["db.rs", "table_definition/operations/copy_profile.rs", "table_definition/operations/copy_profile/portable.rs", "table_definition/operations/delete_profile.rs"]:
            with self.subTest(source=relative):
                source = (SOURCE / relative).read_text().split("\n#[cfg(test)]\nmod tests {", 1)[0]
                self.assertIsNone(DOMAIN_IMPORT.search(source))
                self.assertIsNone(DOMAIN_STORAGE.search(source))
                self.assertNotRegex(source, r"\b(?:accounting_periods|accounting_profile_approvals|journal_line_corrections)\b")

    def test_transactional_journal_operations_cannot_commit_the_callers_transaction(self):
        source = (SOURCE / "accounting/posting/journal.rs").read_text()
        for operation in ["close_journal", "reopen_journal"]:
            with self.subTest(operation=operation):
                body = source.split("pub(crate) async fn " + operation + "_in_transaction(", 1)[1].split("\npub ", 1)[0]
                self.assertIn("tx: &mut Transaction", body)
                self.assertNotIn(".commit(", body)
                self.assertNotIn(".begin(", body)

    def test_portable_profile_rate_storage_belongs_to_the_registered_module(self):
        source = (SOURCE / "table_definition/operations/copy_profile/portable.rs").read_text()
        self.assertNotRegex(source, r"\bprofile_(?:enabled_rate_sources|foreign_currency_sources|foreign_currency_source_defaults)\b")
        for operation in ["validate", "export", "plan", "apply"]:
            self.assertIn("registry()." + operation + "_profile_blueprint(", source)
        module = (SOURCE / "modules/exchange_rates/application/blueprint.rs").read_text()
        self.assertIn("impl ProfileBlueprint for RateBlueprint", module)
        self.assertNotIn(".begin(", module)
        self.assertNotIn(".commit(", module)


if __name__ == "__main__":
    unittest.main()
