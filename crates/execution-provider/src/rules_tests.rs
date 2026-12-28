use super::rules::*;

#[test]
fn given_overlapping_patterns_when_resolved_then_scope_precedence_wins() {
    let rules = [
        ("*", 1),
        ("orders", 2),
        ("*/tenant", 3),
        ("orders/*", 4),
        ("*/*/*", 5),
    ]
    .into_iter()
    .map(|(pattern, capacity)| ConcurrencyRule {
        pattern: pattern.into(),
        capacity,
    })
    .collect::<Vec<_>>();
    assert_eq!(
        resolve("orders", Some("tenant/user"), &rules).unwrap(),
        vec![
            RuleLimit {
                path: "orders".into(),
                capacity: 2
            },
            RuleLimit {
                path: "orders/tenant".into(),
                capacity: 4
            },
            RuleLimit {
                path: "orders/tenant/user".into(),
                capacity: 5
            },
        ]
    );
}

#[test]
fn given_invalid_components_when_resolved_then_rejected() {
    for key in ["/a", "a/b/c", "*", "a b"] {
        assert!(resolve("scope", Some(key), &[]).is_err());
    }
    assert!(resolve("*", None, &[]).is_err());
    assert!(resolve("scope", None, &[]).unwrap().is_empty());
}

#[test]
fn given_each_specificity_when_more_precise_rule_added_then_highest_rank_selected() {
    let patterns = [
        "*/*/*",
        "*/*/user",
        "*/tenant/*",
        "*/tenant/user",
        "orders/*/*",
        "orders/*/user",
        "orders/tenant/*",
        "orders/tenant/user",
    ];
    let mut rules = Vec::new();
    for (rank, pattern) in patterns.into_iter().enumerate() {
        rules.push(ConcurrencyRule {
            pattern: pattern.into(),
            capacity: rank as u32,
        });
        let selected = resolve("orders", Some("tenant/user"), &rules).unwrap();
        assert_eq!(
            selected,
            vec![RuleLimit {
                path: "orders/tenant/user".into(),
                capacity: rank as u32
            }]
        );
    }
}

#[test]
fn given_upstream_pattern_syntax_when_normalized_then_canonical_components_returned() {
    assert_eq!(normalize_pattern(" orders / * / ").unwrap(), "orders/*");
    assert_eq!(resolve("orders", Some("tenant/"), &[]).unwrap(), Vec::new());
}
