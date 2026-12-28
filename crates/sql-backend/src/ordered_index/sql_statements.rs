use std::fmt::Write as _;

use storage_types::{BoundTableInfo, IndexName, ItemKey, StorageError, StorageResult};

use super::{
    OrderedScope,
    models::{MAX_DEPTH, RADIX_STRIDE},
};
use crate::{SqlEngine, SqlLayout, SqlStatement, SqlValue};

pub(crate) fn initialize_statements(engine: impl SqlLayout) -> Vec<String> {
    let blob = engine.engine().blob_type();
    let int = engine.engine().integer_type();
    let entries = engine.relation_name("sys_ordered_entries");
    let mut ddl = Vec::new();
    if engine.engine() == SqlEngine::Postgres {
        let edges = engine.relation_name("sys_ordered_edges");
        ddl.push(format!(
            "CREATE TABLE IF NOT EXISTS {edges} (table_id {blob} NOT NULL, incarnation {blob} NOT \
             NULL, node_id {blob} NOT NULL, label {blob} NOT NULL CHECK(octet_length(label)>0 AND \
             octet_length(label)<={RADIX_STRIDE}), child_id {blob} NOT NULL, is_leaf {int} NOT \
             NULL CHECK(is_leaf IN (0,1)), full_key {blob}, item_value {blob}, evaluated_bytes \
             {int} NOT NULL, reference_count {int} NOT NULL CHECK(reference_count>=0), PRIMARY \
             KEY(node_id,table_id,incarnation,label), UNIQUE(child_id,table_id,incarnation), \
             CHECK((is_leaf=0 AND full_key IS NULL AND item_value IS NULL) OR (is_leaf=1 AND \
             full_key IS NOT NULL AND item_value IS NOT NULL)))"
        ));
        ddl.push(format!(
            "CREATE INDEX IF NOT EXISTS sys_ordered_leaves_scope ON \
             {edges}(table_id,incarnation,child_id) WHERE is_leaf=1"
        ));
        ddl.push(super::postgres_write_sql::write_function(engine));
    } else {
        ddl.push(format!(
            "CREATE TABLE IF NOT EXISTS {entries} (table_id {blob} NOT NULL, incarnation {blob} \
             NOT NULL, full_key {blob} NOT NULL, item_value {blob} NOT NULL, evaluated_bytes \
             {int} NOT NULL, PRIMARY KEY(table_id,incarnation,full_key)){}",
            engine.engine().table_suffix()
        ));
    }
    ddl
}

/// Each EXISTS seeks one covering range in the ordered projection. A complete
/// sort key is followed by the base key, so the inclusive upper bound is the
/// exclusive successor of the entire framed prefix.
pub(crate) fn partition_probe_statement(
    engine: impl SqlLayout,
    table: &BoundTableInfo,
    index: &IndexName,
    partitions: &[String],
    upper: Option<&str>,
) -> StorageResult<Option<SqlStatement>> {
    let binding = table.binding.gsi(index).ok_or_else(|| {
        StorageError::internal("SQL partition probe has no bound secondary index")
    })?;
    // Postgres stores radix edges. Column-backed projections also use a
    // different access path. Both keep the ordinary per-partition query.
    if engine.engine() == SqlEngine::Postgres || !binding.columns.is_empty() {
        return Ok(None);
    }
    let successor = |prefix: &[u8]| {
        super::prefix_upper_bound(prefix)
            .ok_or_else(|| StorageError::internal("unbounded SQL partition prefix"))
    };
    // A complete framed string ends in a padding marker below 255. Its
    // successor never carries into the partition, so every shard shares it.
    let sort_end = upper
        .map(|value| successor(&ItemKey::framed_ordered_string(value)))
        .transpose()?;
    let mut binds = Vec::with_capacity(2 + 2 * partitions.len());
    binds.push(SqlValue::Blob(table.history_id.as_ref().to_vec()));
    binds.push(SqlValue::Blob(binding.build.as_ref().to_vec()));
    let mut sql = String::with_capacity(256 + 16 * partitions.len());
    sql.push_str("WITH probes(ordinal,lo,hi) AS (VALUES ");
    let placeholder = |i| engine.engine().placeholder(i);
    for (ordinal, value) in partitions.iter().enumerate() {
        let lo = ItemKey::framed_ordered_string(value);
        let hi = match &sort_end {
            Some(end) => [lo.as_slice(), end.as_slice()].concat(),
            None => successor(&lo)?,
        };
        binds.push(SqlValue::Blob(lo));
        binds.push(SqlValue::Blob(hi));
        if ordinal > 0 {
            sql.push(',');
        }
        let _ = write!(
            sql,
            "({ordinal},{},{})",
            placeholder(binds.len() - 1),
            placeholder(binds.len())
        );
    }
    // Distinct ordinals contribute disjoint bits. Bit 63 contributes the
    // signed minimum and every other bit together fits in the signed maximum.
    let _ = write!(
        sql,
        ") SELECT COALESCE(SUM(1 << ordinal),0) FROM probes WHERE EXISTS (SELECT 1 FROM {} WHERE \
         table_id={} AND incarnation={} AND full_key>=probes.lo AND full_key<probes.hi)",
        engine.relation_name("sys_ordered_entries"),
        placeholder(1),
        placeholder(2)
    );
    Ok(Some(SqlStatement::new(sql, binds)))
}

pub(crate) struct OrderedRange<'a> {
    pub scope: &'a OrderedScope,
    pub lower: Option<&'a [u8]>,
    pub upper: Option<&'a [u8]>,
    pub forward: bool,
    pub items: u32,
    pub bytes: u64,
}

pub(crate) fn range_statement(
    engine: impl SqlLayout,
    range: OrderedRange<'_>,
) -> StorageResult<SqlStatement> {
    let mut binds = vec![
        SqlValue::Blob(range.scope.history.as_ref().to_vec()),
        SqlValue::Blob(range.scope.incarnation.clone()),
        range
            .lower
            .map_or(SqlValue::Null, |v| SqlValue::Blob(v.to_vec())),
        range
            .upper
            .map_or(SqlValue::Null, |v| SqlValue::Blob(v.to_vec())),
        SqlValue::Integer(i64::from(range.items) + 1),
        SqlValue::Integer(i64::try_from(range.bytes).unwrap_or(i64::MAX)),
    ];
    let entries = engine.relation_name("sys_ordered_entries");
    if engine.engine() != SqlEngine::Postgres {
        binds.pop();
        let p = |n| engine.engine().placeholder(n).to_string();
        return Ok(SqlStatement::new(
            format!(
                "SELECT 0,full_key,item_value,evaluated_bytes,0,0 FROM {entries} WHERE \
                 table_id={} AND incarnation={} AND ({} IS NULL OR full_key>={}) AND ({} IS NULL \
                 OR full_key<{}) ORDER BY full_key {} LIMIT {}",
                p(1),
                p(2),
                p(3),
                p(3),
                p(4),
                p(4),
                if range.forward { "ASC" } else { "DESC" },
                p(5)
            ),
            binds,
        ));
    }
    let edges = engine.relation_name("sys_ordered_edges");
    let (comparison, order, start_bound, stack) = if range.forward {
        (">", "ASC", "$3", "lo")
    } else {
        ("<", "DESC", "$4", "hi")
    };
    let seek_comparison = if range.forward { ">=" } else { "<=" };
    let unbounded = if range.forward {
        "decode('','hex')"
    } else {
        "decode(repeat('ff',1024),'hex')"
    };
    let lo_cmp = "CASE WHEN (m.lo & 3)<>0 THEN m.lo & 3 WHEN n.label<substring($3::bytea FROM \
                  (m.depth*1024+1)::int FOR 1024) THEN 1 WHEN n.label>substring($3::bytea FROM \
                  (m.depth*1024+1)::int FOR 1024) THEN 2 ELSE 0 END";
    let hi_cmp = "CASE WHEN (m.hi & 3)<>0 THEN m.hi & 3 WHEN n.label<substring($4::bytea FROM \
                  (m.depth*1024+1)::int FOR 1024) THEN 1 WHEN n.label>substring($4::bytea FROM \
                  (m.depth*1024+1)::int FOR 1024) THEN 2 ELSE 0 END";
    let stop = if range.forward {
        "(c.hi=2 OR (c.hi=0 AND octet_length($4::bytea)<=c.key_bytes))"
    } else {
        "(c.lo=1 OR (c.lo=0 AND n.is_leaf=1 AND octet_length($3::bytea)>c.key_bytes))"
    };
    let cap = format!("({}*($5::bigint+2)+2)", 2 * MAX_DEPTH);
    // Keep edge IDs first in both indexes. A scope-first alternative lets fresh
    // PostgreSQL statistics choose a scope-wide scan and sort inside each seek.
    // LATERAL LIMIT retains one parameterized identity lookup per traversal
    // step. An empty child seek must mark the current node ascending first.
    // Moving directly to its parent would skip the current node's adjacent
    // siblings.
    let sql = format!(
        r#"WITH RECURSIVE walk(node,depth,ascending,lo,hi,n,total,step,emitted,done,failed) AS (
      SELECT decode(repeat('00',32),'hex'),0::bigint,0::bigint,CASE WHEN $3::bytea IS NULL THEN 2 ELSE 0 END::bigint,CASE WHEN $4::bytea IS NULL THEN 1 ELSE 0 END::bigint,0::bigint,0::bigint,0::bigint,NULL::bytea,0::bigint,0::bigint
      UNION ALL
      SELECT CASE WHEN n.child_id IS NOT NULL THEN n.child_id WHEN m.sibling THEN COALESCE(cur.node_id,w.node) ELSE w.node END,
        CASE WHEN n.child_id IS NOT NULL THEN m.depth+1 WHEN m.sibling THEN GREATEST(w.depth-1,0) ELSE w.depth END,
        CASE WHEN n.child_id IS NULL THEN 1 ELSE 0 END::bigint,
        CASE WHEN n.child_id IS NOT NULL THEN (m.lo<<2)|c.lo WHEN m.sibling THEN w.lo>>2 ELSE w.lo END,
        CASE WHEN n.child_id IS NOT NULL THEN (m.hi<<2)|c.hi WHEN m.sibling THEN w.hi>>2 ELSE w.hi END,
        w.n+CASE WHEN a.emit THEN 1 ELSE 0 END,
        w.total+CASE WHEN a.emit THEN n.evaluated_bytes ELSE 0 END,
        w.step+1,CASE WHEN a.emit THEN n.child_id ELSE NULL END,
        CASE WHEN (n.child_id IS NULL AND w.depth=0) OR (n.child_id IS NOT NULL AND {stop}) THEN 1 ELSE 0 END::bigint,
        CASE WHEN w.depth>0 AND cur.child_id IS NULL THEN 1 ELSE 0 END::bigint
      FROM walk w LEFT JOIN LATERAL (SELECT * FROM {edges} current_edge WHERE current_edge.table_id=$1 AND current_edge.incarnation=$2 AND current_edge.child_id=w.node LIMIT 1) cur ON true
      CROSS JOIN LATERAL (SELECT CASE WHEN w.ascending=1 OR cur.is_leaf=1 THEN cur.node_id ELSE w.node END AS parent,
         CASE WHEN w.ascending=1 OR cur.is_leaf=1 THEN w.lo>>2 ELSE w.lo END AS lo,
         CASE WHEN w.ascending=1 OR cur.is_leaf=1 THEN w.hi>>2 ELSE w.hi END AS hi,
         CASE WHEN w.ascending=1 OR cur.is_leaf=1 THEN w.depth-1 ELSE w.depth END AS depth,
         w.ascending=1 OR COALESCE(cur.is_leaf,0)=1 AS sibling OFFSET 0) m
      LEFT JOIN LATERAL (
        (SELECT e.* FROM {edges} e WHERE e.table_id=$1 AND e.incarnation=$2 AND e.node_id=m.parent AND e.reference_count>0
           AND m.sibling AND e.label {comparison} cur.label ORDER BY e.label {order} LIMIT 1)
        UNION ALL
        (SELECT e.* FROM {edges} e WHERE e.table_id=$1 AND e.incarnation=$2 AND e.node_id=m.parent AND e.reference_count>0
           AND NOT m.sibling AND e.label {seek_comparison} CASE WHEN (m.{stack}&3)=0 THEN substring({start_bound}::bytea FROM (m.depth*1024+1)::int FOR 1024) ELSE {unbounded} END
           ORDER BY e.label {order} LIMIT 1)) n ON true
      CROSS JOIN LATERAL (SELECT ({lo_cmp})::bigint AS lo,({hi_cmp})::bigint AS hi,m.depth*1024+octet_length(n.label) AS key_bytes) c
      CROSS JOIN LATERAL (SELECT n.is_leaf=1 AND (c.lo=2 OR (c.lo=0 AND ( $3::bytea IS NULL OR octet_length($3::bytea)<=c.key_bytes))) AND (c.hi=1 OR (c.hi=0 AND octet_length($4::bytea)>c.key_bytes)) AS emit) a
      WHERE w.done=0 AND w.failed=0 AND w.step<{cap} AND w.n<$5 AND w.total<=$6 AND NOT(w.depth=0 AND w.ascending=1)
    ) SELECT -1::bigint AS ordinal,NULL::bytea AS full_key,NULL::bytea AS item_value,0::bigint AS evaluated_bytes,
         max(step) AS visits,max(CASE WHEN step>={cap} THEN 1 ELSE failed END)::bigint AS failed FROM walk
      UNION ALL SELECT w.step,i.full_key,i.item_value,i.evaluated_bytes,0::bigint,0::bigint FROM walk w
         JOIN LATERAL (SELECT * FROM {edges} payload WHERE payload.table_id=$1 AND payload.incarnation=$2 AND payload.child_id=w.emitted AND payload.is_leaf=1 LIMIT 1) i ON true WHERE w.emitted IS NOT NULL ORDER BY ordinal"#
    );
    Ok(SqlStatement::new(sql, binds))
}

pub(super) fn reclaim_page_statement(
    engine: impl SqlLayout,
    history: storage_types::TableHistoryId,
    incarnation: Option<&[u8]>,
) -> SqlStatement {
    let pg = engine.engine() == SqlEngine::Postgres;
    let relation = engine.relation_name(if pg {
        "sys_ordered_edges"
    } else {
        "sys_ordered_entries"
    });
    let mut binds = vec![SqlValue::Blob(history.as_ref().to_vec())];
    let mut predicate = if let Some(incarnation) = incarnation {
        binds.push(SqlValue::Blob(incarnation.to_vec()));
        format!(" AND incarnation={}", engine.engine().placeholder(2))
    } else {
        String::new()
    };
    if pg {
        predicate.push_str(" AND is_leaf=1");
    }
    SqlStatement::new(
        format!(
            "SELECT incarnation,full_key FROM {relation} WHERE table_id={} {predicate} ORDER BY \
             incarnation,{} LIMIT 64",
            engine.engine().placeholder(1),
            if pg { "child_id" } else { "full_key" }
        ),
        binds,
    )
}

pub(crate) struct PrimaryPage<'a> {
    pub table: &'a storage_types::BoundTableInfo,
    pub start: Option<Vec<u8>>,
    pub forward: bool,
    pub items: u32,
    pub bytes: u64,
    pub columns: &'a [String],
    pub protection: storage_types::ReadProtection,
}

pub(crate) fn primary_page_statement(
    engine: impl SqlLayout,
    page: PrimaryPage<'_>,
) -> StorageResult<SqlStatement> {
    let scope = OrderedScope {
        history: page.table.history_id,
        incarnation: Vec::new(),
    };
    let (lower, upper) = match page.start {
        Some(mut start) if page.forward => {
            start.push(0);
            (Some(start), None)
        }
        Some(start) => (None, Some(start)),
        None => (None, None),
    };
    let (tree, binds) = range_statement(
        engine,
        OrderedRange {
            scope: &scope,
            lower: lower.as_deref(),
            upper: upper.as_deref(),
            forward: page.forward,
            items: page.items,
            bytes: page.bytes,
        },
    )?
    .into_parts();
    let relation = engine.item_table_name(page.table.history_id);
    let protection = engine.engine().query_protection_suffix(page.protection);
    // The lock belongs to this inner primary lookup. Applying FOR UPDATE to
    // the recursive outer query would attempt to lock its UNION and
    // diagnostics.
    Ok(SqlStatement::new(
        format!(
            "SELECT ordered.full_key,{} FROM ({tree}) ordered LEFT JOIN LATERAL (SELECT * FROM \
             \"{relation}\" candidate WHERE candidate.\"{}\"=sha256(ordered.full_key) LIMIT \
             1{protection}) stored ON true WHERE ordered.ordinal>=0 OR ordered.failed<>0 ORDER BY \
             ordered.ordinal",
            page.columns.join(","),
            crate::primary_key_layout::PRIMARY_KEY_COLUMN
        ),
        binds,
    ))
}
