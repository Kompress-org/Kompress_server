use super::support::Fixture;
use super::*;

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn cached_reads_and_navigation_only_visit_rows_owned_by_the_requested_profile(pool: PgPool) {
    let fixture = Fixture::new(&pool).await;
    let targets = [
        fixture.target("first", "First target").await,
        fixture.target("second", "Second target").await,
    ];
    let mut ids = [Vec::new(), Vec::new()];
    for ordinal in 0..3 {
        for (index, profile) in ["first", "second"].into_iter().enumerate() {
            ids[index].push(
                fixture
                    .entry(
                        profile,
                        targets[index].inserted_id,
                        &format!("{profile}-{ordinal}"),
                    )
                    .await
                    .inserted_id,
            );
        }
    }
    for _ in 0..2 {
        for (index, profile) in ["first", "second"].into_iter().enumerate() {
            assert_eq!(fixture.count(profile, "entries").await, 3);
            for (ordinal, &id) in ids[index].iter().enumerate() {
                let row = fixture.get(profile, "entries", id).await.unwrap();
                assert_eq!(row.data["computed"], format!("{profile}-{ordinal}"));
                assert_eq!(
                    row.data["Reference"],
                    targets[index].inserted_id.to_string()
                );
                assert_eq!(
                    row.resolved_links["Reference"].saved.as_ref().unwrap().data["Target label"],
                    if index == 0 {
                        "First target"
                    } else {
                        "Second target"
                    }
                );
                assert!(!row.data.contains_key("profile_id"));
                assert!(!row.data.contains_key("target_version"));
                let positioned = fixture
                    .rows
                    .get_table_data_by_position(request(
                        fixture.admin,
                        data::GetTableDataByPositionRequest {
                            profile_name: profile.into(),
                            table_name: "entries".into(),
                            position: ordinal as i32 + 1,
                            navigation_mode: data::RowNavigationMode::Position as i32,
                            ..Default::default()
                        },
                    ))
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(positioned.data["id"], id.to_string());
                assert_eq!(positioned.navigation.unwrap().total, 3);
            }
            for &foreign in &ids[1 - index] {
                assert_eq!(
                    fixture
                        .get(profile, "entries", foreign)
                        .await
                        .unwrap_err()
                        .code(),
                    Code::NotFound
                );
                assert_eq!(
                    fixture
                        .rows
                        .get_table_data_by_position(request(
                            fixture.admin,
                            data::GetTableDataByPositionRequest {
                                profile_name: profile.into(),
                                table_name: "entries".into(),
                                record_id: foreign,
                                navigation_mode: data::RowNavigationMode::Position as i32,
                                ..Default::default()
                            }
                        ))
                        .await
                        .unwrap_err()
                        .code(),
                    Code::NotFound
                );
            }
            let last = fixture
                .rows
                .get_last_table_data(request(
                    fixture.admin,
                    data::GetLastTableDataRequest {
                        profile_name: profile.into(),
                        table_name: "entries".into(),
                        navigation_mode: data::RowNavigationMode::Position as i32,
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(last.last_id, ids[index][2]);
            assert_eq!(last.navigation.unwrap().total, 3);
            for (direction, anchor, expected) in [
                (data::RowIdDirection::Next, ids[index][0], ids[index][1]),
                (data::RowIdDirection::Previous, ids[index][2], ids[index][1]),
            ] {
                let adjacent = fixture
                    .rows
                    .get_adjacent_table_data(request(
                        fixture.admin,
                        data::GetAdjacentTableDataRequest {
                            profile_name: profile.into(),
                            table_name: "entries".into(),
                            anchor_id: anchor,
                            direction: direction as i32,
                            ..Default::default()
                        },
                    ))
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(adjacent.row.unwrap().data["id"], expected.to_string());
            }
        }
    }
    let second_before = fixture.snapshot("second").await;
    fixture
        .rows
        .delete_table_data(request(
            fixture.writer,
            data::DeleteTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                record_id: ids[0][1],
                expected_revision: 1,
            },
        ))
        .await
        .unwrap();
    assert_eq!(fixture.count("first", "entries").await, 2);
    let next = fixture
        .rows
        .get_adjacent_table_data(request(
            fixture.admin,
            data::GetAdjacentTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                anchor_id: ids[0][0],
                direction: data::RowIdDirection::Next as i32,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(next.row.unwrap().data["id"], ids[0][2].to_string());
    assert_eq!(fixture.snapshot("second").await, second_before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn search_filters_limits_and_alias_changes_cannot_escape_profile_scope(pool: PgPool) {
    let fixture = Fixture::new(&pool).await;
    let search = server::search::structured::grpc::Search2Service {
        db_pool: pool.clone(),
    };
    let mut expected = [Vec::new(), Vec::new()];
    for (index, profile) in ["first", "second"].into_iter().enumerate() {
        let target = fixture
            .target(profile, &format!("{profile} private target"))
            .await;
        for suffix in ["a", "b"] {
            expected[index].push(
                fixture
                    .entry(
                        profile,
                        target.inserted_id,
                        &format!("shared {profile} {suffix}"),
                    )
                    .await
                    .inserted_id,
            );
        }
    }
    fixture
        .rename_input("first", fixture.table_ids[0], "Memo🙂")
        .await;
    for (index, profile, alias) in [(0, "first", "Memo🙂"), (1, "second", "computed")] {
        let foreign = if index == 0 { "second" } else { "first" };
        for text_query in [None, Some("shared".into()), Some(profile.into())] {
            let result = search
                .search_table(request(
                    fixture.admin,
                    search2::Search2Request {
                        profile_name: profile.into(),
                        table_name: "entries".into(),
                        text_query,
                        order_by: Some("id".into()),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(result.total_count, 2);
            assert_eq!(
                result.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
                expected[index]
            );
            for hit in result.hits {
                assert!(!hit.content_json.contains(&format!("shared {foreign}")));
                let content: serde_json::Value = serde_json::from_str(&hit.content_json).unwrap();
                assert!(content.get(alias).is_some());
                assert!(content.get("profile_id").is_none());
            }
        }
        let limited = search
            .search_table(request(
                fixture.admin,
                search2::Search2Request {
                    profile_name: profile.into(),
                    table_name: "entries".into(),
                    text_query: Some("shared".into()),
                    limit: Some(1),
                    order_by: Some(alias.into()),
                    order_desc: Some(true),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(limited.total_count, 2);
        assert_eq!(
            limited.hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            [expected[index][1]]
        );
        let foreign_text = search
            .search_table(request(
                fixture.admin,
                search2::Search2Request {
                    profile_name: profile.into(),
                    table_name: "entries".into(),
                    text_query: Some(format!("shared {foreign}")),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(foreign_text.total_count, 0);
        assert!(foreign_text.hits.is_empty());
        let foreign_id = search
            .search_table(request(
                fixture.admin,
                search2::Search2Request {
                    profile_name: profile.into(),
                    table_name: "entries".into(),
                    column_filters: vec![search2::ColumnFilter {
                        column_name: "id".into(),
                        filter_type: search2::FilterType::Equals as i32,
                        value: expected[1 - index][0].to_string(),
                        value2: None,
                    }],
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(foreign_id.total_count, 0);
        assert!(foreign_id.hits.is_empty());
        for private in ["profile_id", "target_version"] {
            assert!(
                search
                    .search_table(request(
                        fixture.admin,
                        search2::Search2Request {
                            profile_name: profile.into(),
                            table_name: "entries".into(),
                            order_by: Some(private.into()),
                            ..Default::default()
                        }
                    ))
                    .await
                    .is_err()
            );
            assert!(
                search
                    .search_table(request(
                        fixture.admin,
                        search2::Search2Request {
                            profile_name: profile.into(),
                            table_name: "entries".into(),
                            column_filters: vec![search2::ColumnFilter {
                                column_name: private.into(),
                                filter_type: search2::FilterType::IsNotNull as i32,
                                ..Default::default()
                            }],
                            ..Default::default()
                        }
                    ))
                    .await
                    .is_err()
            );
        }
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn foreign_ids_cannot_be_updated_confirmed_versioned_deleted_or_inspected_for_impact(
    pool: PgPool,
) {
    let fixture = Fixture::new(&pool).await;
    let mut entries = Vec::new();
    for profile in ["first", "second"] {
        let target = fixture.target(profile, profile).await;
        entries.push(fixture.entry(profile, target.inserted_id, profile).await);
    }
    let before = [
        fixture.snapshot("first").await,
        fixture.snapshot("second").await,
    ];
    for (index, profile) in ["first", "second"].into_iter().enumerate() {
        let foreign = &entries[1 - index];
        for values in [
            HashMap::new(),
            HashMap::from([("computed".into(), text("injected"))]),
        ] {
            let update = data::PutTableDataRequest {
                profile_name: profile.into(),
                table_name: "entries".into(),
                id: foreign.inserted_id,
                expected_revision: foreign.row_revision,
                data: value_writes(values),
            };
            assert_eq!(
                fixture
                    .rows
                    .put_table_data(request(fixture.writer, update.clone()))
                    .await
                    .unwrap_err()
                    .code(),
                Code::NotFound
            );
            assert_eq!(
                fixture
                    .rows
                    .put_table_data_confirmed(request(
                        fixture.writer,
                        data::PutTableDataConfirmedRequest {
                            change_review: None,
                            update: Some(update),
                            expected_affected_profiles: vec![profile.into()],
                        }
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                Code::NotFound
            );
        }
        assert_eq!(
            fixture
                .rows
                .save_row_version(request(
                    fixture.writer,
                    data::SaveRowVersionRequest {
                        profile_name: profile.into(),
                        table_name: "entries".into(),
                        id: foreign.inserted_id,
                        expected_revision: foreign.row_revision,
                    }
                ))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            fixture
                .rows
                .delete_table_data(request(
                    fixture.writer,
                    data::DeleteTableDataRequest {
                        profile_name: profile.into(),
                        table_name: "entries".into(),
                        record_id: foreign.inserted_id,
                        expected_revision: foreign.row_revision,
                    }
                ))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(
            fixture
                .rows
                .get_table_update_impact(request(
                    fixture.writer,
                    data::TableUpdateImpactRequest {
                        profile_name: profile.into(),
                        table_name: "entries".into(),
                        id: foreign.inserted_id,
                    }
                ))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        assert_eq!(fixture.snapshot("first").await, before[0]);
        assert_eq!(fixture.snapshot("second").await, before[1]);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn ownership_and_internal_link_fields_cannot_be_forged_in_any_write_path(pool: PgPool) {
    let fixture = Fixture::new(&pool).await;
    let target = fixture.target("first", "First target").await;
    let row = fixture.entry("first", target.inserted_id, "Original").await;
    let other = fixture.target("second", "Second target").await;
    fixture
        .entry("second", other.inserted_id, "Untouched")
        .await;
    let foreign_owner: i64 = sqlx::query_scalar("SELECT id FROM schemas WHERE name = 'second'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let before = [
        fixture.snapshot("first").await,
        fixture.snapshot("second").await,
    ];
    let import_id = fixture.begin_import(fixture.admin, "first").await;
    for private in [
        "profile_id",
        "PROFILE_ID",
        "schema_id",
        "target_version",
        "unknown",
    ] {
        let mut values = managed_row("Valid", target.inserted_id);
        values.insert(private.into(), text(&foreign_owner.to_string()));
        assert_eq!(
            fixture
                .insert("first", "entries", values.clone())
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(
            fixture
                .rows
                .put_table_data(request(
                    fixture.writer,
                    data::PutTableDataRequest {
                        profile_name: "first".into(),
                        table_name: "entries".into(),
                        id: row.inserted_id,
                        expected_revision: row.row_revision,
                        data: value_writes(values.clone()),
                    }
                ))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(
            fixture
                .stage(
                    fixture.admin,
                    &import_id,
                    "first",
                    "entries",
                    vec![data::TableDataImportRow {
                        data: value_writes(values),
                        reference_match:
                            common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
                        link_matches: Vec::new(),
                    }]
                )
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(fixture.snapshot("first").await, before[0]);
        assert_eq!(fixture.snapshot("second").await, before[1]);
    }
    let staged: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM table_data_import_staged_rows WHERE import_id = $1",
    )
    .bind(Uuid::parse_str(&import_id).unwrap())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(staged, 0);
    fixture.abort(fixture.admin, &import_id).await;
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn historical_versions_and_soft_deletion_preserve_the_other_profiles_rows_and_search_jobs(
    pool: PgPool,
) {
    let fixture = Fixture::new(&pool).await;
    let mut entries = Vec::new();
    let mut saved_versions = Vec::new();
    for profile in ["first", "second"] {
        let target = fixture.target(profile, profile).await;
        let entry = fixture
            .entry(profile, target.inserted_id, &format!("{profile} original"))
            .await;
        saved_versions.push(
            fixture
                .rows
                .save_row_version(request(
                    fixture.writer,
                    data::SaveRowVersionRequest {
                        profile_name: profile.into(),
                        table_name: "entries".into(),
                        id: entry.inserted_id,
                        expected_revision: entry.row_revision,
                    },
                ))
                .await
                .unwrap()
                .into_inner(),
        );
        entries.push(entry);
    }
    let second_before = fixture.snapshot("second").await;
    fixture
        .get("first", "entries", entries[0].inserted_id)
        .await
        .unwrap();
    fixture
        .get("second", "entries", entries[1].inserted_id)
        .await
        .unwrap();
    fixture
        .rename_input("first", fixture.table_ids[0], "Memo🙂")
        .await;
    let updated = fixture
        .rows
        .put_table_data(request(
            fixture.writer,
            data::PutTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                id: entries[0].inserted_id,
                expected_revision: saved_versions[0].row_revision,
                data: value_writes([("Memo🙂".into(), text("first changed"))]),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let saved_version = fixture
        .rows
        .save_row_version(request(
            fixture.writer,
            data::SaveRowVersionRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                id: entries[0].inserted_id,
                expected_revision: updated.row_revision,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(saved_version.saved_version, 2);
    fixture
        .rows
        .delete_table_data(request(
            fixture.writer,
            data::DeleteTableDataRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                record_id: entries[0].inserted_id,
                expected_revision: saved_version.row_revision,
            },
        ))
        .await
        .unwrap();
    assert_eq!(
        fixture
            .get("first", "entries", entries[0].inserted_id)
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    for (version, value) in [(1, "first original"), (2, "first changed")] {
        let historical = fixture
            .rows
            .get_table_data_version(request(
                fixture.admin,
                data::GetTableDataVersionRequest {
                    profile_name: "first".into(),
                    table_name: "entries".into(),
                    id: entries[0].inserted_id,
                    version,
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(historical.data["Memo🙂"], value);
        assert!(!historical.data.contains_key("profile_id"));
        assert!(!historical.data.contains_key("computed"));
    }
    for (index, profile) in ["first", "second"].into_iter().enumerate() {
        for version in [0, 1, 2, 3, 99] {
            assert_eq!(
                fixture
                    .rows
                    .get_table_data_version(request(
                        fixture.admin,
                        data::GetTableDataVersionRequest {
                            profile_name: profile.into(),
                            table_name: "entries".into(),
                            id: entries[1 - index].inserted_id,
                            version,
                        }
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                Code::NotFound
            );
        }
    }
    assert_eq!(fixture.snapshot("second").await, second_before);
    assert_eq!(
        fixture
            .get("second", "entries", entries[1].inserted_id)
            .await
            .unwrap()
            .data["computed"],
        "second original"
    );
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn duplicate_foreign_labels_do_not_affect_own_links_scripts_projections_or_imports(
    pool: PgPool,
) {
    let fixture = Fixture::new(&pool).await;
    let first = fixture.target("first", "Same label").await;
    let second = fixture.target("second", "Same label").await;
    fixture.target("second", "Same label").await;
    fixture.target("second", "Foreign secret").await;
    for &table_id in &fixture.table_ids {
        server::table_script::post_table_script(
            &pool,
            common::proto::kompress::table_script::PostTableScriptRequest {
                table_definition_id: table_id,
                target_column: "Result".into(),
                script: r#"(steel_get_column "Reference" "Target label")"#.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    }
    let second_before = fixture.snapshot("second").await;
    let values = |reference| {
        HashMap::from([
            ("computed".into(), text("Owned input")),
            ("Reference".into(), reference),
            ("Result".into(), text("Same label")),
        ])
    };
    let inserted = fixture
        .insert("first", "entries", values(text("Same label")))
        .await
        .unwrap();
    let row = fixture
        .get("first", "entries", inserted.inserted_id)
        .await
        .unwrap();
    assert_eq!(row.data["Reference"], first.inserted_id.to_string());
    assert_eq!(row.data["Result"], "Same label");
    assert_eq!(row.data["Linked label"], "Same label");
    assert_eq!(row.resolved_links["Reference"].id, first.inserted_id);
    let first_before = fixture.snapshot("first").await;
    for reference in [crate::test_support::link_cell(second.inserted_id), text("Foreign secret")] {
        assert_eq!(
            fixture
                .insert("first", "entries", values(reference))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(fixture.snapshot("first").await, first_before);
        assert_eq!(fixture.snapshot("second").await, second_before);
    }
    let import_id = fixture.begin_import(fixture.admin, "first").await;
    fixture
        .stage(
            fixture.admin,
            &import_id,
            "first",
            "entries",
            vec![data::TableDataImportRow {
                data: value_writes(values(text("Same label"))),
                reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key
                    as i32,
                link_matches: vec![data::ImportLinkMatch {
                    link_column: "Reference".into(),
                    by: Some(data::import_link_match::By::DisplayValue(common::proto::kompress::common::Empty {})),
                }],
            }],
        )
        .await
        .unwrap();
    let committed = fixture
        .rows
        .commit_table_data_import(request(
            fixture.admin,
            data::CommitTableDataImportRequest { import_id },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(committed.inserted_rows, 1);
    let source = server::catalog::shared::table_source::load(&pool, fixture.table_ids[0]).await.unwrap().read_sql();
    let references: Vec<(i64, String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT target_id, computed, projected FROM {source} entry ORDER BY id",
    ))).fetch_all(&pool).await.unwrap();
    assert_eq!(
        references,
        vec![(first.inserted_id, "Same label".into(), "Same label".into()); 2]
    );
    assert_eq!(fixture.snapshot("second").await, second_before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn failed_import_rolls_back_rows_and_outbox_without_disturbing_another_profiles_session(
    pool: PgPool,
) {
    let fixture = Fixture::new(&pool).await;
    let first = fixture.target("first", "First target").await;
    let second = fixture.target("second", "Second target").await;
    fixture
        .entry("first", first.inserted_id, "First existing")
        .await;
    fixture
        .entry("second", second.inserted_id, "Second existing")
        .await;
    let first_import = fixture.begin_import(fixture.admin, "first").await;
    let second_import = fixture.begin_import(fixture.admin, "second").await;
    let imported = |reference| data::TableDataImportRow {
        data: value_writes(managed_row("Imported", reference)),
        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
        link_matches: Vec::new(),
    };
    fixture
        .stage(
            fixture.admin,
            &first_import,
            "first",
            "entries",
            vec![imported(first.inserted_id), imported(second.inserted_id)],
        )
        .await
        .unwrap();
    fixture
        .stage(
            fixture.admin,
            &second_import,
            "second",
            "entries",
            vec![imported(second.inserted_id)],
        )
        .await
        .unwrap();
    let staged_before: Vec<Vec<u8>> = sqlx::query_scalar("SELECT row_payload FROM table_data_import_staged_rows WHERE import_id = $1 ORDER BY ordinal")
        .bind(Uuid::parse_str(&second_import).unwrap()).fetch_all(&pool).await.unwrap();
    let before = [
        fixture.snapshot("first").await,
        fixture.snapshot("second").await,
    ];
    let error = fixture
        .rows
        .commit_table_data_import(request(
            fixture.admin,
            data::CommitTableDataImportRequest {
                import_id: first_import.clone(),
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{error}");
    assert_eq!(
        error
            .metadata()
            .get(common::grpc_error::IMPORT_FAILED_ROW_INDEX_METADATA_KEY)
            .and_then(|value| value.to_str().ok()),
        Some("1")
    );
    assert_eq!(fixture.snapshot("first").await, before[0]);
    assert_eq!(fixture.snapshot("second").await, before[1]);
    let staged_after: Vec<Vec<u8>> = sqlx::query_scalar("SELECT row_payload FROM table_data_import_staged_rows WHERE import_id = $1 ORDER BY ordinal")
        .bind(Uuid::parse_str(&second_import).unwrap()).fetch_all(&pool).await.unwrap();
    assert_eq!(staged_after, staged_before);
    fixture.abort(fixture.admin, &first_import).await;
    for _ in 0..2 {
        let committed = fixture
            .rows
            .commit_table_data_import(request(
                fixture.admin,
                data::CommitTableDataImportRequest {
                    import_id: second_import.clone(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(committed.inserted_rows, 1);
        assert_eq!(fixture.count("second", "entries").await, 2);
        assert_eq!(fixture.snapshot("first").await, before[0]);
    }
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn import_sessions_are_owned_by_the_actor_and_recheck_the_destination_permissions(
    pool: PgPool,
) {
    let fixture = Fixture::new(&pool).await;
    let writer = lifecycle_writer(&pool).await;
    sqlx::query("INSERT INTO role_permissions (role, object, action) VALUES ('lifecycle_writer', 'data:first/entries', 'import')")
        .execute(&pool).await.unwrap();
    rbac::reload(&pool).await.unwrap();
    let first = fixture.target("first", "First target").await;
    let second = fixture.target("second", "Second target").await;
    let admin_import = fixture.begin_import(fixture.admin, "second").await;
    let row = |reference| data::TableDataImportRow {
        data: value_writes(managed_row("Imported", reference)),
        reference_match: common::proto::kompress::tables_data::ImportReferenceMatch::Key as i32,
        link_matches: Vec::new(),
    };
    fixture
        .stage(
            fixture.admin,
            &admin_import,
            "second",
            "entries",
            vec![row(second.inserted_id)],
        )
        .await
        .unwrap();
    assert_eq!(
        fixture
            .stage(
                writer,
                &admin_import,
                "second",
                "entries",
                vec![row(first.inserted_id)]
            )
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert_eq!(
        fixture
            .rows
            .commit_table_data_import(request(
                writer,
                data::CommitTableDataImportRequest {
                    import_id: admin_import.clone(),
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::NotFound
    );
    assert!(
        !fixture
            .rows
            .abort_table_data_import(request(
                writer,
                data::AbortTableDataImportRequest {
                    import_id: admin_import.clone(),
                }
            ))
            .await
            .unwrap()
            .into_inner()
            .success
    );
    let writer_import = fixture.begin_import(writer, "second").await;
    assert_eq!(
        fixture
            .stage(
                writer,
                &writer_import,
                "second",
                "entries",
                vec![row(second.inserted_id)]
            )
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    fixture.abort(writer, &writer_import).await;
    let own_import = fixture.begin_import(writer, "first").await;
    fixture
        .stage(
            writer,
            &own_import,
            "first",
            "entries",
            vec![row(first.inserted_id)],
        )
        .await
        .unwrap();
    sqlx::query(
        "DELETE FROM role_permissions WHERE role = 'lifecycle_writer' AND action = 'import'",
    )
    .execute(&pool)
    .await
    .unwrap();
    rbac::reload(&pool).await.unwrap();
    let before = [
        fixture.snapshot("first").await,
        fixture.snapshot("second").await,
    ];
    assert_eq!(
        fixture
            .rows
            .commit_table_data_import(request(
                writer,
                data::CommitTableDataImportRequest {
                    import_id: own_import.clone(),
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(fixture.snapshot("first").await, before[0]);
    assert_eq!(fixture.snapshot("second").await, before[1]);
    fixture.abort(writer, &own_import).await;
    fixture
        .rows
        .commit_table_data_import(request(
            fixture.admin,
            data::CommitTableDataImportRequest {
                import_id: admin_import,
            },
        ))
        .await
        .unwrap();
    assert_eq!(fixture.count("first", "entries").await, 0);
    assert_eq!(fixture.count("second", "entries").await, 1);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn a_profile_grant_cannot_be_used_to_address_another_profiles_catalog_or_rows(pool: PgPool) {
    let fixture = Fixture::new(&pool).await;
    let writer = lifecycle_writer(&pool).await;
    let first = fixture.target("first", "First target").await;
    let second = fixture.target("second", "Second target").await;
    let own = fixture.entry("first", first.inserted_id, "Own").await;
    let foreign = fixture.entry("second", second.inserted_id, "Private").await;
    assert!(
        fixture
            .rows
            .get_table_data(request(
                writer,
                data::GetTableDataRequest {
                    profile_name: "first".into(),
                    table_name: "entries".into(),
                    id: own.inserted_id,
                }
            ))
            .await
            .is_ok()
    );
    let before = fixture.snapshot("second").await;
    assert_eq!(
        fixture
            .rows
            .get_table_data(request(
                writer,
                data::GetTableDataRequest {
                    profile_name: "second".into(),
                    table_name: "entries".into(),
                    id: foreign.inserted_id,
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        fixture
            .rows
            .get_table_data_version(request(
                writer,
                data::GetTableDataVersionRequest {
                    profile_name: "second".into(),
                    table_name: "entries".into(),
                    id: foreign.inserted_id,
                    version: 1,
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        fixture
            .rows
            .get_table_data_count(request(
                writer,
                data::GetTableDataCountRequest {
                    profile_name: "second".into(),
                    table_name: "entries".into(),
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        fixture
            .rows
            .put_table_data(request(
                writer,
                data::PutTableDataRequest {
                    profile_name: "second".into(),
                    table_name: "entries".into(),
                    id: foreign.inserted_id,
                    expected_revision: foreign.row_revision,
                    data: value_writes([("computed".into(), text("Injected"))]),
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        fixture
            .rows
            .delete_table_data(request(
                writer,
                data::DeleteTableDataRequest {
                    profile_name: "second".into(),
                    table_name: "entries".into(),
                    record_id: foreign.inserted_id,
                    expected_revision: foreign.row_revision,
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        fixture
            .rows
            .save_row_version(request(
                writer,
                data::SaveRowVersionRequest {
                    profile_name: "second".into(),
                    table_name: "entries".into(),
                    id: foreign.inserted_id,
                    expected_revision: foreign.row_revision,
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let search = server::search::structured::grpc::Search2Service {
        db_pool: pool.clone(),
    };
    assert_eq!(
        search
            .search_table(request(
                writer,
                search2::Search2Request {
                    profile_name: "second".into(),
                    table_name: "entries".into(),
                    ..Default::default()
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let catalog = TableDefinitionService::new(fixture.db.clone())
        .get_table_catalog(request(
            writer,
            td::GetTableCatalogRequest {
                profile_name: Some("second".into()),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(catalog.tables.is_empty());
    assert_eq!(fixture.snapshot("second").await, before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn foreign_storage_links_cannot_expand_private_rows_or_block_their_owner(pool: PgPool) {
    let fixture = Fixture::new(&pool).await;
    let first = fixture.target("first", "Private first sentinel").await;
    let second = fixture.target("second", "Second label").await;
    let foreign_entry = fixture
        .entry("second", second.inserted_id, "Second input")
        .await;
    sqlx::query("UPDATE catalog_entries SET target_id = $2 WHERE id = $1")
        .bind(foreign_entry.inserted_id)
        .bind(first.inserted_id)
        .execute(&pool)
        .await
        .unwrap();
    for _ in 0..2 {
        let row = fixture
            .get("second", "entries", foreign_entry.inserted_id)
            .await
            .unwrap();
        let link = &row.resolved_links["Reference"];
        assert_eq!(
            link.status,
            data::ResolvedTableLinkStatus::Unavailable as i32
        );
        assert!(link.saved.is_none());
        assert!(link.newer.is_none());
        assert!(
            row.data
                .values()
                .all(|value| !value.contains("Private first sentinel"))
        );
    }
    let before = fixture.snapshot("second").await;
    let impact = fixture
        .rows
        .get_table_update_impact(request(
            fixture.writer,
            data::TableUpdateImpactRequest {
                profile_name: "first".into(),
                table_name: "targets".into(),
                id: first.inserted_id,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(impact.affected_profiles.is_empty());
    let updated = fixture
        .rows
        .put_table_data(request(
            fixture.writer,
            data::PutTableDataRequest {
                profile_name: "first".into(),
                table_name: "targets".into(),
                id: first.inserted_id,
                expected_revision: first.row_revision,
                data: value_writes([("Target label".into(), text("First changed"))]),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    fixture
        .rows
        .delete_table_data(request(
            fixture.writer,
            data::DeleteTableDataRequest {
                profile_name: "first".into(),
                table_name: "targets".into(),
                record_id: first.inserted_id,
                expected_revision: updated.row_revision,
            },
        ))
        .await
        .unwrap();
    assert_eq!(fixture.snapshot("second").await, before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn deleting_an_empty_profile_preserves_shared_storage_and_the_populated_profile(
    pool: PgPool,
) {
    let fixture = Fixture::new(&pool).await;
    let second = fixture.target("second", "Second target").await;
    let entry = fixture
        .entry("second", second.inserted_id, "Second input")
        .await;
    let public = fixture
        .get("second", "entries", entry.inserted_id)
        .await
        .unwrap();
    assert_eq!(fixture.count("first", "entries").await, 0);
    let before = fixture.snapshot("second").await;
    server::table_definition::delete_profile(
        &fixture.db,
        td::DeleteProfileRequest {
            profile_name: "first".into(),
        },
    )
    .await
    .unwrap();
    assert!(sqlx::query_scalar::<_, bool>("SELECT to_regclass('public.catalog_entries') IS NOT NULL AND to_regclass('public.catalog_targets') IS NOT NULL")
        .fetch_one(&pool).await.unwrap());
    assert_eq!(fixture.snapshot("second").await, before);
    assert_eq!(
        fixture
            .get("second", "entries", entry.inserted_id)
            .await
            .unwrap(),
        public
    );
    assert_eq!(
        server::table_definition::delete_profile(
            &fixture.db,
            td::DeleteProfileRequest {
                profile_name: "second".into(),
            }
        )
        .await
        .unwrap_err()
        .code(),
        Code::FailedPrecondition
    );
    assert_eq!(fixture.snapshot("second").await, before);
}

#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn concurrent_profile_writes_have_independent_revisions_and_validation_rules(pool: PgPool) {
    use common::proto::kompress::table_validation::{
        self as validation, table_validation_service_server::TableValidationService,
    };
    let fixture = Fixture::new(&pool).await;
    let mut entries = Vec::new();
    for profile in ["first", "second"] {
        let target = fixture.target(profile, profile).await;
        entries.push(fixture.entry(profile, target.inserted_id, profile).await);
    }
    let validation_service = server::table_validation::grpc::TableValidationSvc {
        db: fixture.db.clone(),
    };
    validation_service
        .update_field_validation(request(
            fixture.admin,
            validation::UpdateFieldValidationRequest {
                profile_name: "first".into(),
                table_name: "entries".into(),
                data_key: "computed".into(),
                validation: Some(validation::FieldValidation {
                    required: true,
                    allowed_values: Some(validation::AllowedValues {
                        values: vec!["first".into(), "first changed".into()],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                update_mask: Some(prost_types::FieldMask {
                    paths: [
                        "limits",
                        "pattern",
                        "allowed_values",
                        "external_validation_enabled",
                        "mask",
                        "required",
                        "locked",
                    ]
                    .into_iter()
                    .map(String::from)
                    .collect(),
                }),
            },
        ))
        .await
        .unwrap();
    let update = |index: usize, profile: &str, value: &str| data::PutTableDataRequest {
        profile_name: profile.into(),
        table_name: "entries".into(),
        id: entries[index].inserted_id,
        expected_revision: entries[index].row_revision,
        data: value_writes([("computed".into(), text(value))]),
    };
    let (first, second) = tokio::join!(
        fixture
            .rows
            .put_table_data(request(fixture.writer, update(0, "first", "first changed"))),
        fixture.rows.put_table_data(request(
            fixture.writer,
            update(1, "second", "second unrestricted")
        )),
    );
    let first = first.unwrap().into_inner();
    let second = second.unwrap().into_inner();
    assert_eq!(first.row_revision, entries[0].row_revision + 1);
    assert_eq!(second.row_revision, entries[1].row_revision + 1);
    let before = [
        fixture.snapshot("first").await,
        fixture.snapshot("second").await,
    ];
    assert!(
        fixture
            .rows
            .put_table_data(request(
                fixture.writer,
                data::PutTableDataRequest {
                    expected_revision: first.row_revision,
                    ..update(0, "first", "second unrestricted")
                }
            ))
            .await
            .is_err()
    );
    assert_eq!(fixture.snapshot("first").await, before[0]);
    assert_eq!(fixture.snapshot("second").await, before[1]);
    assert_eq!(
        fixture
            .get("first", "entries", entries[0].inserted_id)
            .await
            .unwrap()
            .data["computed"],
        "first changed"
    );
    assert_eq!(
        fixture
            .get("second", "entries", entries[1].inserted_id)
            .await
            .unwrap()
            .data["computed"],
        "second unrestricted"
    );
}

#[cfg(feature = "datafusion")]
async fn analytics_rows(
    service: &server::analytics::AnalyticsServiceImpl,
    actor: Uuid,
    profile: &str,
    sql: &str,
) -> Vec<Vec<String>> {
    use common::proto::kompress::analytics::{
        ExecuteAnalyticsQueryRequest, analytics_service_server::AnalyticsService,
        analytics_value::Kind,
    };
    use tokio_stream::StreamExt;
    let mut stream = service
        .execute_analytics_query(request(
            actor,
            ExecuteAnalyticsQueryRequest {
                profile_name: profile.into(),
                sql: sql.into(),
                max_rows: 100,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let mut rows = Vec::new();
    let mut finished = false;
    while let Some(batch) = stream.next().await {
        let batch = batch.unwrap();
        if batch.is_final {
            assert!(!batch.truncated);
            assert_eq!(batch.row_count, rows.len() as u64);
            finished = true;
        }
        rows.extend(batch.rows.into_iter().map(|row| {
            row.values
                .into_iter()
                .map(|value| match value.kind.unwrap() {
                    Kind::StringValue(value) => value,
                    Kind::Int64Value(value) => value.to_string(),
                    Kind::Uint64Value(value) => value.to_string(),
                    other => panic!("Unexpected analytics value: {other:?}"),
                })
                .collect::<Vec<_>>()
        }));
    }
    assert!(finished);
    rows
}

#[cfg(feature = "datafusion")]
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn analytics_joins_aggregates_and_broad_predicates_keep_profile_rows_private(pool: PgPool) {
    use common::proto::kompress::analytics::{
        ExecuteAnalyticsQueryRequest, GetAnalyticsCatalogRequest,
        analytics_service_server::AnalyticsService,
    };
    let fixture = Fixture::new(&pool).await;
    for profile in ["first", "second"] {
        let target = fixture.target(profile, &format!("{profile} target")).await;
        fixture
            .entry(profile, target.inserted_id, &format!("{profile} one"))
            .await;
        fixture
            .entry(profile, target.inserted_id, &format!("{profile} two"))
            .await;
    }
    let connection_url = std::env::var("TEST_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap();
    let url = url::Url::parse(&connection_url).unwrap();
    let config = server::db::DatabaseConfig {
        username: url.username().into(),
        password: url.password().unwrap_or_default().into(),
        host: url.host_str().unwrap().into(),
        port: url.port().unwrap_or(5432),
        max_connections: 5,
        database_name: sqlx::query_scalar("SELECT current_database()")
            .fetch_one(&pool)
            .await
            .unwrap(),
    };
    let engine = server::analytics::AnalyticsEngine::new(&config, &pool)
        .await
        .unwrap();
    let service = server::analytics::AnalyticsServiceImpl::new(
        server::analytics::AnalyticsRuntime::new(pool.clone(), engine),
    );
    for profile in ["first", "second", "first"] {
        assert_eq!(
            analytics_rows(
                &service,
                fixture.admin,
                profile,
                "SELECT COUNT(*) FROM entries WHERE computed = 'no match'"
            )
            .await,
            vec![vec!["0".to_string()]]
        );
        assert_eq!(
            analytics_rows(
                &service,
                fixture.admin,
                profile,
                "SELECT COUNT(*) FROM (SELECT id FROM entries LIMIT 1) limited"
            )
            .await,
            vec![vec!["1".to_string()]]
        );
        assert_eq!(
            analytics_rows(
                &service,
                fixture.admin,
                profile,
                "SELECT computed FROM entries ORDER BY id"
            )
            .await,
            vec![
                vec![format!("{profile} one")],
                vec![format!("{profile} two")]
            ]
        );
        for sql in [
            "SELECT COUNT(*) FROM entries WHERE computed = 'no match' OR TRUE",
            r#"SELECT COUNT(*) FROM entries e JOIN targets t ON e."Reference" = t.id OR TRUE"#,
        ] {
            assert_eq!(
                analytics_rows(&service, fixture.admin, profile, sql).await,
                vec![vec!["2".to_string()]]
            );
        }
        assert_eq!(analytics_rows(&service, fixture.admin, profile,
            r#"SELECT e.computed, t."Target label" FROM entries e JOIN targets t ON e."Reference" = t.id ORDER BY e.id"#).await,
            vec![vec![format!("{profile} one"), format!("{profile} target")], vec![format!("{profile} two"), format!("{profile} target")]]);
        let foreign = if profile == "first" {
            "second"
        } else {
            "first"
        };
        for sql in [
            "SELECT * FROM public.catalog_entries".into(),
            format!("SELECT * FROM {foreign}.entries"),
            "SELECT profile_id FROM entries".into(),
            "SELECT target_version FROM entries".into(),
        ] {
            assert!(
                service
                    .execute_analytics_query(request(
                        fixture.admin,
                        ExecuteAnalyticsQueryRequest {
                            profile_name: profile.into(),
                            sql,
                            max_rows: 100,
                        }
                    ))
                    .await
                    .is_err()
            );
        }
    }
    let writer = lifecycle_writer(&pool).await;
    assert_eq!(
        analytics_rows(&service, writer, "first", "SELECT COUNT(*) FROM entries").await,
        vec![vec!["2".to_string()]]
    );
    assert_eq!(
        service
            .get_analytics_catalog(request(
                writer,
                GetAnalyticsCatalogRequest {
                    profile_name: "second".into(),
                }
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let denied = service
        .execute_analytics_query(request(
            writer,
            ExecuteAnalyticsQueryRequest {
                profile_name: "second".into(),
                sql: "SELECT COUNT(*) FROM entries".into(),
                max_rows: 100,
            },
        ))
        .await
        .err()
        .unwrap();
    assert_eq!(denied.code(), Code::PermissionDenied);
}

#[cfg(feature = "tantivy")]
#[sqlx::test(migrations = false)]
#[serial_test::serial]
async fn fulltext_hits_counts_and_filtered_rows_stay_scoped_after_saving_a_version_and_deletion(pool: PgPool) {
    use common::proto::kompress::search::{self as search_api, searcher_server::Searcher};
    struct IndexCleanup(Vec<std::path::PathBuf>);
    impl Drop for IndexCleanup {
        fn drop(&mut self) {
            for path in &self.0 {
                let _ = std::fs::remove_dir_all(path);
            }
        }
    }
    let (db, admin) = setup(&pool).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let profiles = [
        format!("isolation_a_{suffix}"),
        format!("isolation_b_{suffix}"),
    ];
    let paths = profiles
        .iter()
        .map(|profile| {
            common::search::search_index_path(&common::search::search_index_root(), profile)
        })
        .collect::<Vec<_>>();
    assert!(paths.iter().all(|path| !path.exists()));
    let _cleanup = IndexCleanup(paths);
    sqlx::query("CREATE TABLE public.isolation_search_rows (id BIGSERIAL PRIMARY KEY, profile_id BIGINT NOT NULL, body TEXT NOT NULL, private_payload TEXT NOT NULL DEFAULT 'unexposed storage value')")
        .execute(&pool).await.unwrap();
    let exposure = ExposedTable::shared("isolation_search_rows")
        .scope_by_profile("profile_id")
        .named("records")
        .catalog_managed()
        .columns(["body"])
        .alias("body", "Label")
        .display_by("body");
    let (indexer, _receiver) = tokio::sync::mpsc::channel(32);
    let mut entries = Vec::new();
    for (index, profile) in profiles.iter().enumerate() {
        server::table_definition::post_table_definition(
            &db,
            td::PostTableDefinitionRequest {
                profile_name: profile.clone(),
                table_name: "notes".into(),
                columns: vec![td::ColumnDefinition {
                    name: "Note".into(),
                    field_type: "text".into(),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await
        .unwrap();
        set_modules(&db, admin, profile, &["documents_text"])
            .await
            .unwrap();
        attach_exposed(&db, profile, &exposure).await;
        entries.push(
            server::tables_data::post_table_data(
                &db,
                data::PostTableDataRequest {
                    profile_name: profile.clone(),
                    table_name: "records".into(),
                    data: value_writes([(
                        "Label".into(),
                        text(&format!("isolationsentinel owner{index}")),
                    )]),
                },
                &indexer,
            )
            .await
            .unwrap(),
        );
    }
    server::search::synchronize_search_index(&pool)
        .await
        .unwrap();
    let service = server::search::fulltext::grpc::AuthorizedSearchService::new(pool.clone());
    let writer = super::support::data_writer(&pool, &[&profiles[0], &profiles[1]]).await;
    let query = |index: usize| search_api::SearchRequest {
        profile_name: profiles[index].clone(),
        table_name: Some("records".into()),
        free_query: "isolationsentinel".into(),
        ..Default::default()
    };
    for index in 0..2 {
        assert_eq!(
            service
                .count(request(admin, query(index)))
                .await
                .unwrap()
                .into_inner()
                .count,
            1
        );
        let hits = service
            .search(request(admin, query(index)))
            .await
            .unwrap()
            .into_inner()
            .hits;
        assert_eq!(
            hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
            [entries[index].inserted_id]
        );
        assert!(
            !hits[0]
                .content_json
                .contains(&format!("owner{}", 1 - index))
        );
        let row = service
            .get_filtered_row(request(admin, query(index)))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(row.data["id"], entries[index].inserted_id.to_string());
        assert_eq!(row.navigation.unwrap().total, 1);
        assert_eq!(
            service
                .get_filtered_row(request(
                    admin,
                    search_api::SearchRequest {
                        offset: Some(1),
                        ..query(index)
                    }
                ))
                .await
                .unwrap_err()
                .code(),
            Code::NotFound
        );
        for free_query in ["isolationsentinel", ""] {
            for ordered in [false, true] {
                let request_data = search_api::SearchRequest {
                    free_query: free_query.into(),
                    order: ordered.then(|| search_api::SearchOrder {
                        column: "Label".into(),
                        direction: search_api::SearchOrderDirection::Asc as i32,
                    }),
                    ..query(index)
                };
                let count = service.count(request(admin, request_data.clone())).await;
                if free_query.is_empty() {
                    assert_eq!(count.unwrap_err().code(), Code::InvalidArgument);
                } else {
                    assert_eq!(count.unwrap().into_inner().count, 1);
                }
                let hits = service
                    .search(request(admin, request_data.clone()))
                    .await
                    .unwrap()
                    .into_inner()
                    .hits;
                assert_eq!(
                    hits.iter().map(|hit| hit.id).collect::<Vec<_>>(),
                    [entries[index].inserted_id]
                );
                let content: serde_json::Value =
                    serde_json::from_str(&hits[0].content_json).unwrap();
                assert_eq!(content["Label"], format!("isolationsentinel owner{index}"));
                for hidden in ["body", "profile_id", "private_payload"] {
                    assert!(
                        content.get(hidden).is_none(),
                        "Search exposed internal column {hidden}"
                    );
                }
                let row = service.get_filtered_row(request(admin, request_data)).await;
                if free_query.is_empty() {
                    assert_eq!(row.unwrap_err().code(), Code::InvalidArgument);
                } else {
                    let row = row.unwrap().into_inner();
                    assert_eq!(row.data["id"], entries[index].inserted_id.to_string());
                    assert_eq!(row.navigation.unwrap().total, 1);
                }
            }
        }
    }
    for index in 0..2 {
        for column in [
            "body",
            "profile_id",
            "private_payload",
            "account_id",
            "missing",
        ] {
            let invalid_order = search_api::SearchRequest {
                order: Some(search_api::SearchOrder {
                    column: column.into(),
                    direction: search_api::SearchOrderDirection::Asc as i32,
                }),
                ..query(index)
            };
            assert_eq!(
                service
                    .search(request(admin, invalid_order))
                    .await
                    .unwrap_err()
                    .code(),
                Code::InvalidArgument
            );
        }
    }
    drop(service);
    let rows = TablesDataService {
        db_pool: db.clone(),
        indexer_tx: indexer,
    };
    let saved_version = rows
        .save_row_version(request(
            writer,
            data::SaveRowVersionRequest {
                profile_name: profiles[0].clone(),
                table_name: "records".into(),
                id: entries[0].inserted_id,
                expected_revision: entries[0].row_revision,
            },
        ))
        .await
        .unwrap()
        .into_inner();
    rows.delete_table_data(request(
        writer,
        data::DeleteTableDataRequest {
            profile_name: profiles[0].clone(),
            table_name: "records".into(),
            record_id: entries[0].inserted_id,
            expected_revision: saved_version.row_revision,
        },
    ))
    .await
    .unwrap();
    server::search::synchronize_search_index(&pool)
        .await
        .unwrap();
    let service = server::search::fulltext::grpc::AuthorizedSearchService::new(pool.clone());
    assert_eq!(
        service
            .count(request(admin, query(0)))
            .await
            .unwrap()
            .into_inner()
            .count,
        0
    );
    assert_eq!(
        service
            .count(request(admin, query(1)))
            .await
            .unwrap()
            .into_inner()
            .count,
        1
    );
    for index in 0..2 {
        let historical = search_api::SearchRequest {
            version_scope: search_api::SearchVersionScope::SavedVersions as i32,
            ..query(index)
        };
        let hits = service
            .search(request(admin, historical.clone()))
            .await
            .unwrap()
            .into_inner()
            .hits;
        assert_eq!(hits.len(), if index == 0 { 1 } else { 0 });
        assert!(
            hits.iter()
                .all(|hit| hit.id == entries[index].inserted_id && hit.is_saved_version)
        );
        assert_eq!(
            service
                .count(request(admin, historical))
                .await
                .unwrap()
                .into_inner()
                .count,
            hits.len() as u64
        );
    }
}
