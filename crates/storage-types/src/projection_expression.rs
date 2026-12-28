use std::ops::Deref;

use smallvec::SmallVec;

use crate::{
    AttributeMap, AttributeValue, AttributeValueLookup, IndexName, ProjectionType, StorageError,
    StorageResult, StoredTableInfo, WireItem,
};

pub fn validate_gsi_projection(
    table_info: &StoredTableInfo,
    index_name: Option<&IndexName>,
    projection_expression: Option<&str>,
    attributes_to_get: Option<&[String]>,
    expression_attribute_names: Option<&crate::VecMap<String, String>>,
) -> StorageResult<()> {
    if !gsi_requires_projection_validation(table_info, index_name) {
        return Ok(());
    }
    let requested = requested_top_level_attributes(
        projection_expression,
        attributes_to_get,
        expression_attribute_names,
    );
    validate_gsi_required_attributes(table_info, index_name, requested.iter().map(String::as_str))
}

fn gsi_requires_projection_validation(
    table_info: &StoredTableInfo,
    index_name: Option<&IndexName>,
) -> bool {
    let Some(index_name) = index_name else {
        return false;
    };
    let Some(index) = table_info
        .global_secondary_indexes
        .as_ref()
        .and_then(|indexes| indexes.iter().find(|index| index.index_name == *index_name))
    else {
        return false;
    };
    !index
        .projection
        .projection_type
        .as_ref()
        .is_none_or(|projection_type| *projection_type == ProjectionType::All)
}

/// Rejects requested (projected) attributes that a non-`ALL` GSI does not
/// project; AWS cannot fetch them from the base table.
pub fn validate_gsi_required_attributes<'a>(
    table_info: &StoredTableInfo,
    index_name: Option<&IndexName>,
    requested: impl IntoIterator<Item = &'a str>,
) -> StorageResult<()> {
    let Some((index_name, unprojected)) =
        unprojected_gsi_attributes(table_info, index_name, requested)
    else {
        return Ok(());
    };
    Err(StorageError::validation(format!(
        "One or more parameter values were invalid: Global secondary index {index_name} does not \
         project [{}]",
        unprojected.join(", ")
    )))
}

/// Rejects a Query `FilterExpression` naming attributes that a non-`ALL`
/// secondary index does not project. Scan evaluates such a filter against
/// the projected index item instead and does not call this.
pub fn validate_gsi_filter_attributes<'a>(
    table_info: &StoredTableInfo,
    index_name: Option<&IndexName>,
    filter_attributes: impl IntoIterator<Item = &'a str>,
) -> StorageResult<()> {
    let Some((index_name, unprojected)) =
        unprojected_gsi_attributes(table_info, index_name, filter_attributes)
    else {
        return Ok(());
    };
    Err(StorageError::validation(format!(
        "One or more parameter values were invalid: Secondary index {index_name} does not project \
         one or more filter attributes: [{}]",
        unprojected.join(", ")
    )))
}

/// Rejects `Select: ALL_ATTRIBUTES` on a GSI whose projection is not `ALL`.
pub fn validate_gsi_select(
    table_info: &StoredTableInfo,
    index_name: Option<&IndexName>,
    select: Option<&str>,
) -> StorageResult<()> {
    let Some(index_name) = index_name.filter(|_| select == Some("ALL_ATTRIBUTES")) else {
        return Ok(());
    };
    if !gsi_requires_projection_validation(table_info, Some(index_name)) {
        return Ok(());
    }
    Err(StorageError::validation(format!(
        "One or more parameter values were invalid: Select type ALL_ATTRIBUTES is not supported \
         for global secondary index {index_name} because its projection type is not ALL"
    )))
}

/// The index name and the distinct unprojected attributes in request order,
/// or `None` when every attribute is available.
fn unprojected_gsi_attributes<'a, 'i>(
    table_info: &'i StoredTableInfo,
    index_name: Option<&'i IndexName>,
    requested: impl IntoIterator<Item = &'a str>,
) -> Option<(&'i IndexName, Vec<&'a str>)> {
    let index_name = index_name?;
    let index = table_info
        .global_secondary_indexes
        .as_ref()
        .and_then(|indexes| indexes.iter().find(|index| index.index_name == *index_name))?;
    if index
        .projection
        .projection_type
        .as_ref()
        .is_none_or(|projection_type| *projection_type == ProjectionType::All)
    {
        return None;
    }

    let mut unprojected: Vec<&str> = Vec::new();
    for attribute_name in requested {
        if !gsi_projects_attribute(table_info, index, attribute_name)
            && !unprojected.contains(&attribute_name)
        {
            unprojected.push(attribute_name);
        }
    }
    (!unprojected.is_empty()).then_some((index_name, unprojected))
}

fn requested_top_level_attributes(
    projection_expression: Option<&str>,
    attributes_to_get: Option<&[String]>,
    expression_attribute_names: Option<&crate::VecMap<String, String>>,
) -> Vec<String> {
    if let Some(expression) = projection_expression {
        return expression
            .split(',')
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .filter_map(|path| parse_projection_path(path, expression_attribute_names))
            .filter_map(|path| match path.first() {
                Some(ProjectionSegment::Key(name)) => Some((*name).to_owned()),
                _ => None,
            })
            .collect();
    }
    attributes_to_get.map_or_else(Vec::new, <[String]>::to_vec)
}

fn gsi_projects_attribute(
    table_info: &StoredTableInfo,
    index: &crate::GlobalSecondaryIndex,
    attribute_name: &str,
) -> bool {
    // Every index row carries the storage table stamp its item has, so
    // single-table reads can project and check it.
    attribute_name == crate::single_table_entity::TABLE_STAMP_ATTR
        || table_info
            .key_schema
            .iter()
            .chain(index.key_schema.iter())
            .any(|key| key.attribute_name == attribute_name)
        || (index.projection.projection_type == Some(ProjectionType::Include)
            && index
                .projection
                .non_key_attributes
                .as_ref()
                .is_some_and(|attributes| attributes.iter().any(|name| name == attribute_name)))
}

pub struct AttributeProjection<'a> {
    /// Distinct top-level names in request order.
    roots: SmallVec<[&'a str; 8]>,
    /// Parsed paths when any path is not one top-level name; `None` projects
    /// `roots` directly.
    nested: Option<Vec<ProjectionPath<'a>>>,
}

impl<'a> AttributeProjection<'a> {
    #[must_use]
    pub fn from_expression(
        expression: &'a str,
        expression_attribute_names: Option<&'a crate::VecMap<String, String>>,
    ) -> Self {
        let paths = expression
            .split(',')
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .filter_map(|path| parse_projection_path(path, expression_attribute_names))
            .collect::<Vec<_>>();
        let mut roots = SmallVec::new();
        for path in &paths {
            if let Some(ProjectionSegment::Key(root)) = path.first() {
                push_distinct(&mut roots, root);
            }
        }
        let top_level = paths
            .iter()
            .all(|path| matches!(path.as_ref(), [ProjectionSegment::Key(_)]));
        Self {
            roots,
            nested: (!top_level).then_some(paths),
        }
    }

    #[must_use]
    pub fn from_attributes(attributes: &'a [String]) -> Self {
        let mut roots = SmallVec::new();
        for name in attributes {
            push_distinct(&mut roots, name);
        }
        Self {
            roots,
            nested: None,
        }
    }

    #[must_use]
    pub fn new(
        projection_expression: Option<&'a str>,
        attributes_to_get: Option<&'a [String]>,
        expression_attribute_names: Option<&'a crate::VecMap<String, String>>,
    ) -> Option<Self> {
        if let Some(expression) = projection_expression {
            return Some(Self::from_expression(
                expression,
                expression_attribute_names,
            ));
        }
        attributes_to_get.map(Self::from_attributes)
    }

    #[must_use]
    pub fn project<Item>(&self, item: &Item) -> AttributeMap
    where Item: AttributeValueLookup + ?Sized {
        if let Some(paths) = self.nested.as_deref() {
            return project_paths(item, paths);
        }
        AttributeMap::from_distinct(self.roots.iter().filter_map(|root| {
            item.get_attribute_value(root)
                .map(|value| ((*root).to_owned(), value.clone()))
        }))
    }

    /// Distinct top-level attribute names the projection reads.
    pub fn visit_root_names(&self, visit: &mut impl FnMut(&'a str)) {
        for root in &self.roots {
            visit(root);
        }
    }

    /// Decode only the projected top-level names, then project.
    fn project_selected_roots(&self, item: &WireItem) -> StorageResult<AttributeMap> {
        let selected = item.project_attributes(&self.roots)?;
        Ok(match self.nested.as_deref() {
            Some(paths) => project_paths(&selected, paths),
            None => selected,
        })
    }

    /// Decode only the projected top-level names, then project and encode.
    pub fn project_wire(&self, item: &WireItem) -> StorageResult<WireItem> {
        if self.nested.is_none() {
            return item.project_wire_attributes(&self.roots);
        }
        WireItem::try_from(&self.project_selected_roots(item)?)
    }

    /// As `project_wire`, but `None` when the projection selects no attribute.
    pub fn project_wire_nonempty(&self, item: &WireItem) -> StorageResult<Option<WireItem>> {
        if self.nested.is_none() {
            let projected = item.project_wire_attributes(&self.roots)?;
            return Ok((projected.payload_len() > "{}".len()).then_some(projected));
        }
        let projected = self.project_selected_roots(item)?;
        if projected.is_empty() {
            return Ok(None);
        }
        WireItem::try_from(&projected).map(Some)
    }
}

fn push_distinct<'a>(roots: &mut SmallVec<[&'a str; 8]>, root: &'a str) {
    if !roots.contains(&root) {
        roots.push(root);
    }
}

fn project_paths(
    item: &(impl AttributeValueLookup + ?Sized),
    paths: &[ProjectionPath<'_>],
) -> AttributeMap {
    let mut root = ProjectedValue::Map(Vec::new());
    for path in paths {
        if let Some(value) = lookup_document_path(item, path.iter().cloned()) {
            insert_projected_value(&mut root, path, value.clone());
        }
    }
    root.into_attribute_map().unwrap_or_default()
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProjectionSegment<'a> {
    Key(&'a str),
    Index(usize),
}

/// A parsed document path that borrows names from its expression and aliases.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectionPath<'a>(SmallVec<[ProjectionSegment<'a>; 2]>);

impl<'a> Deref for ProjectionPath<'a> {
    type Target = [ProjectionSegment<'a>];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

pub fn parse_projection_path<'a>(
    path: &'a str,
    attribute_names: Option<&'a crate::VecMap<String, String>>,
) -> Option<ProjectionPath<'a>> {
    let mut segments = SmallVec::new();
    let bytes = path.as_bytes();
    let mut cursor = 0usize;
    while cursor < bytes.len() {
        match bytes[cursor] {
            b'.' => cursor += 1,
            b'[' => {
                cursor += 1;
                let end = bytes.get(cursor..)?.iter().position(|byte| *byte == b']')? + cursor;
                let index = path.get(cursor..end)?.parse().ok()?;
                segments.push(ProjectionSegment::Index(index));
                cursor = end + 1;
            }
            _ => {
                let end = bytes[cursor..]
                    .iter()
                    .position(|byte| matches!(*byte, b'.' | b'['))
                    .map_or(path.len(), |offset| cursor + offset);
                let raw = path.get(cursor..end)?;
                let key = attribute_names
                    .and_then(|names| names.get(raw))
                    .map_or(raw, String::as_str);
                segments.push(ProjectionSegment::Key(key));
                cursor = end;
            }
        }
    }
    Some(ProjectionPath(segments))
}

pub(crate) fn lookup_document_path<'a, 'path>(
    item: &'a (impl AttributeValueLookup + ?Sized),
    mut path: impl Iterator<Item = ProjectionSegment<'path>>,
) -> Option<&'a AttributeValue> {
    let ProjectionSegment::Key(key) = path.next()? else {
        return None;
    };
    let mut value = item.get_attribute_value(key)?;
    for segment in path {
        value = match (segment, value) {
            (ProjectionSegment::Key(key), AttributeValue::M(map)) => map.get(key)?,
            (ProjectionSegment::Index(index), AttributeValue::L(list)) => list.get(index)?,
            _ => return None,
        };
    }
    Some(value)
}

/// A partial document built from projected paths. Projections name few
/// paths, so children are kept in small vectors searched linearly.
enum ProjectedValue<'a> {
    Leaf(AttributeValue),
    Map(Vec<(&'a str, ProjectedValue<'a>)>),
    List(Vec<(usize, ProjectedValue<'a>)>),
}

impl ProjectedValue<'_> {
    fn into_attribute_value(self) -> AttributeValue {
        match self {
            Self::Leaf(value) => value,
            Self::Map(map) => AttributeValue::M(AttributeMap::from_distinct(
                map.into_iter()
                    .map(|(key, value)| (key.to_owned(), value.into_attribute_value())),
            )),
            Self::List(mut values) => {
                values.sort_unstable_by_key(|(index, _)| *index);
                AttributeValue::L(
                    values
                        .into_iter()
                        .map(|(_, value)| value.into_attribute_value())
                        .collect(),
                )
            }
        }
    }

    fn into_attribute_map(self) -> Option<AttributeMap> {
        let Self::Map(map) = self else {
            return None;
        };
        Some(AttributeMap::from_distinct(map.into_iter().map(
            |(key, value)| (key.to_owned(), value.into_attribute_value()),
        )))
    }
}

fn insert_projected_value<'a>(
    target: &mut ProjectedValue<'a>,
    path: &[ProjectionSegment<'a>],
    value: AttributeValue,
) {
    let Some((segment, rest)) = path.split_first() else {
        *target = ProjectedValue::Leaf(value);
        return;
    };

    let child = match segment {
        ProjectionSegment::Key(key) => {
            if !matches!(target, ProjectedValue::Map(_)) {
                *target = ProjectedValue::Map(Vec::new());
            }
            let ProjectedValue::Map(map) = target else {
                return;
            };
            child_entry(map, *key, rest)
        }
        ProjectionSegment::Index(index) => {
            if !matches!(target, ProjectedValue::List(_)) {
                *target = ProjectedValue::List(Vec::new());
            }
            let ProjectedValue::List(list) = target else {
                return;
            };
            child_entry(list, *index, rest)
        }
    };
    insert_projected_value(child, rest, value);
}

fn child_entry<'v, 'a, K: PartialEq>(
    children: &'v mut Vec<(K, ProjectedValue<'a>)>,
    key: K,
    rest: &[ProjectionSegment<'_>],
) -> &'v mut ProjectedValue<'a> {
    let position = match children.iter().position(|(existing, _)| *existing == key) {
        Some(position) => position,
        None => {
            children.push((key, next_projected_value(rest)));
            children.len() - 1
        }
    };
    &mut children[position].1
}

fn next_projected_value<'a>(rest: &[ProjectionSegment<'_>]) -> ProjectedValue<'a> {
    match rest.first() {
        Some(ProjectionSegment::Index(_)) => ProjectedValue::List(Vec::new()),
        _ => ProjectedValue::Map(Vec::new()),
    }
}
