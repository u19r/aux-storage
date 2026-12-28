use crate::single_table_keys::{parse_entity_indexers, parse_gsi_expressions};

#[test]
fn given_indexed_fields_when_parsing_then_uses_wire_names_in_ordinal_order() {
    let input = syn::parse_quote! {
        #[serde(rename_all = "PascalCase")]
        struct Order {
            #[single_table(indexer = 1)]
            #[wire_item(rename = "customer_id")]
            customer_id: String,
            #[single_table(indexer = 0)]
            order_id: String,
        }
    };

    let indexers = parse_entity_indexers(&input).expect("valid indexers");

    assert_eq!(indexers.len(), 2);
    assert_eq!(indexers[0].field, "order_id");
    assert_eq!(indexers[0].attribute_name, "OrderId");
    assert_eq!(indexers[0].ordinal, 0);
    assert_eq!(indexers[1].field, "customer_id");
    assert_eq!(indexers[1].attribute_name, "customer_id");
    assert_eq!(indexers[1].ordinal, 1);
}

#[test]
fn given_indexer_gap_when_parsing_then_reports_expected_ordinal() {
    let input = syn::parse_quote! {
        struct Order {
            #[single_table(indexer = 1)]
            customer_id: String,
        }
    };

    let error = parse_entity_indexers(&input).expect_err("gap must fail");

    assert!(error.to_string().contains("expected 0"));
}

#[test]
fn given_duplicate_wire_names_when_parsing_then_rejects_declaration() {
    let input = syn::parse_quote! {
        struct Order {
            #[single_table(indexer = 0)]
            #[serde(rename = "relationship_id")]
            customer_id: String,
            #[single_table(indexer = 1)]
            #[wire_item(rename = "relationship_id")]
            account_id: String,
        }
    };

    let error = parse_entity_indexers(&input).expect_err("duplicate must fail");

    assert!(error.to_string().contains("relationship_id` is duplicated"));
}

#[test]
fn given_duplicate_ordinals_when_parsing_then_rejects_declaration() {
    let input = syn::parse_quote! {
        struct Order {
            #[single_table(indexer = 0)]
            customer_id: String,
            #[single_table(indexer = 0)]
            account_id: String,
        }
    };

    let error = parse_entity_indexers(&input).expect_err("duplicate ordinal must fail");

    assert!(error.to_string().contains("expected 1"));
}

#[test]
fn given_more_than_maximum_indexers_when_parsing_then_rejects_declaration() {
    let fields = (0_u8..33).map(|ordinal| {
        let field = quote::format_ident!("field_{ordinal}");
        quote::quote! {
            #[single_table(indexer = #ordinal)]
            #field: String
        }
    });
    let input = syn::parse2(quote::quote! {
        struct Order {
            #(#fields),*
        }
    })
    .expect("test struct");

    let error = parse_entity_indexers(&input).expect_err("excess indexers must fail");

    assert!(error.to_string().contains("at most 32 indexers"));
}

#[test]
fn given_gsi_key_expressions_when_parsing_then_accepts_valid_rust_expressions() {
    let span = syn::parse_str::<syn::Ident>("Entity").expect("ident");

    let (pk, sk) = parse_gsi_expressions(
        &span,
        1,
        Some("Some(format!(\"USER#{}\", self.user_id))"),
        Some("self.created_at.to_string().into()"),
    )
    .expect("valid gsi expressions");

    assert_eq!(
        quote::quote!(#pk).to_string(),
        "Some (format ! (\"USER#{}\" , self . user_id))"
    );
    assert_eq!(
        quote::quote!(#sk).to_string(),
        "self . created_at . to_string () . into ()"
    );
}

#[test]
fn given_missing_gsi_key_expression_when_parsing_then_names_required_side() {
    let span = syn::parse_str::<syn::Ident>("Entity").expect("ident");

    let error = match parse_gsi_expressions(&span, 2, Some("Some(self.pk.clone())"), None) {
        Ok(_) => panic!("missing sk should fail"),
        Err(error) => error,
    };

    assert!(error.to_string().contains("gsi2_sk_expr required"));
}

#[test]
fn given_invalid_gsi_expression_when_parsing_then_reports_index_and_side() {
    let span = syn::parse_str::<syn::Ident>("Entity").expect("ident");

    let error = match parse_gsi_expressions(&span, 3, Some("Some("), Some("Some(self.sk.clone())"))
    {
        Ok(_) => panic!("invalid pk should fail"),
        Err(error) => error,
    };

    assert!(
        error
            .to_string()
            .contains("invalid gsi3_pk_expr expression")
    );
}

#[test]
fn given_persisted_time_fields_when_validating_then_only_millisecond_instants_pass() {
    let cases: [(syn::DeriveInput, Option<&str>); 9] = [
        (
            syn::parse_quote! { struct E { created_at: TimestampMillis, ttl: TimestampSeconds } },
            None,
        ),
        (
            syn::parse_quote! { struct E { expires_at: Option<storage::types::TimestampMillis> } },
            None,
        ),
        (
            syn::parse_quote! { struct E { created_at: jiff::Timestamp } },
            Some("jiff::Timestamp"),
        ),
        (
            syn::parse_quote! { struct E { seen: Vec<Option<Timestamp>> } },
            Some("jiff::Timestamp"),
        ),
        (
            syn::parse_quote! { struct E { expires_at: TimestampSeconds } },
            Some("epoch seconds"),
        ),
        (
            syn::parse_quote! { struct E { next_attempt_at_ms: TimestampMillis } },
            Some("unit"),
        ),
        (
            syn::parse_quote! { struct E { ttl_at: TimestampMillis } },
            Some("reserved"),
        ),
        (
            syn::parse_quote! { struct E { lease_until: Option<i64> } },
            Some("raw integer"),
        ),
        (
            syn::parse_quote! { struct E { observed_at: String } },
            Some("raw integer or string"),
        ),
    ];

    for (input, expected) in cases {
        let result = crate::derive_helpers::validate_persisted_time_fields(&input);
        match expected {
            None => assert!(result.is_ok(), "{result:?}"),
            Some(fragment) => {
                let message = result.expect_err("must be rejected").to_string();
                assert!(message.contains(fragment), "{message}");
            }
        }
    }
}

#[test]
fn generated_partition_key_can_be_an_indexer() {
    let input = syn::parse_quote! {
        #[single_table(entity_type = "OM", pk_expr = "self.user_key()", pk_indexer = 1)]
        struct Membership {
            #[single_table(indexer = 0)]
            org_id: String,
        }
    };
    let indexers = parse_entity_indexers(&input).expect("valid partition indexer");
    assert_eq!(indexers.len(), 2);
    assert_eq!(indexers[1].field, "pk");
    assert_eq!(indexers[1].attribute_name, "pk");
    assert_eq!(indexers[1].ordinal, 1);
}

#[test]
fn generated_partition_indexer_rejects_gaps_and_duplicates() {
    for attributes in [
        quote::quote!(pk_indexer = 1),
        quote::quote!(pk_indexer = 0, pk_indexer = 0),
    ] {
        let input = syn::parse2(quote::quote! {
            #[single_table(#attributes)]
            struct Membership { user_id: String }
        })
        .expect("struct");
        assert!(parse_entity_indexers(&input).is_err());
    }
}
