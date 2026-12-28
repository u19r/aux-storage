use storage_types::{
    KeyAttributeType, KeyType, ReadSequenceInputCardinality, ReadSequenceNode,
    ReadSequenceNodeOperation as Op, ReadSequenceOnMissing,
};

use super::executor::PreparedReadSequence;
use crate::{MappedQueryGet, TableMetadataCache};

impl PreparedReadSequence {
    pub(super) fn mapping(&self, cache: &TableMetadataCache) -> Option<MappedQueryGet> {
        let [root, child, rest @ ..] = self.plan.request.nodes.as_slice() else {
            return None;
        };
        let Op::Query(query) = &root.operation else {
            return None;
        };
        if root.inputs.as_ref().is_some_and(|i| !i.is_empty())
            || rest
                .iter()
                .any(|node| !matches!(node.operation, Op::Get(_)))
        {
            return None;
        }
        let (mut plan, attribute) = Self::direct_get(cache, root, query, child)?;
        // Bound native concurrency to two ranges. More complex graphs
        // retain the first mapping and execute remaining Gets normally.
        if let [sibling] = rest
            && let Some((other, other_attribute)) = Self::direct_get(cache, root, query, sibling)
            && plan.target_history_id == other.target_history_id
            && plan.indexer == other.indexer
            && plan.sort.is_some()
            && plan.sort != other.sort
            && attribute == other_attribute
        {
            plan.sibling_sort = other.sort;
        }
        Some(plan)
    }

    fn direct_get<'a>(
        cache: &TableMetadataCache,
        root: &ReadSequenceNode,
        query: &storage_types::QueryRequest,
        child: &'a ReadSequenceNode,
    ) -> Option<(MappedQueryGet, &'a str)> {
        let Op::Get(get) = &child.operation else {
            return None;
        };
        let inputs = child.inputs.as_ref()?;
        if inputs.len() != 1 {
            return None;
        }
        let (name, input) = inputs.first_key_value()?;
        let hint = input.mapped_key_source.as_ref()?;
        if input.from.node != root.name
            || input.from.select.0 != format!("$.Query.Items[*].{}", hint.attribute_name())
            || !matches!(input.cardinality, ReadSequenceInputCardinality::Many)
            || !matches!(input.on_missing, ReadSequenceOnMissing::Skip)
            || child.iterate.as_ref() != Some(name)
        {
            return None;
        }
        let source = cache.candidate(&query.table_name).0?;
        let target = cache.candidate(&get.table_name).0?;
        if target.table.key_schema.len() != get.key.len() {
            return None;
        }
        let mut sort = None;
        for key in &target.table.key_schema {
            if !target.table.attribute_definitions.iter().any(|a| {
                a.attribute_name == key.attribute_name && a.attribute_type == KeyAttributeType::S
            }) {
                return None;
            }
            let value = get.key.get(&key.attribute_name)?;
            match key.key_type {
                KeyType::Hash
                    if storage_types::read_sequence_input_marker_name(value)
                        == Some(name.as_str()) => {}
                KeyType::Range => {
                    let storage_types::AttributeValue::S(value) = value else {
                        return None;
                    };
                    if value.is_empty() {
                        return None;
                    }
                    sort = Some(value.clone());
                }
                _ => return None,
            }
        }
        Some((
            MappedQueryGet {
                source_history_id: source.table.history_id,
                target_history_id: target.table.history_id,
                index_name: query.index_name.clone(),
                indexer: hint.indexer(),
                sort,
                sibling_sort: None,
            },
            hint.attribute_name(),
        ))
    }
}
