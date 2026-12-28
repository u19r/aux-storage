use super::models::{MAX_KEY_BYTES, RADIX_STRIDE};
use crate::SqlLayout;

pub(super) fn write_function(engine: impl SqlLayout) -> String {
    let edges = engine.relation_name("sys_ordered_edges");
    let function = engine.relation_name("sys_ordered_write");
    format!(
        r#"CREATE OR REPLACE FUNCTION {function}(p_table bytea,p_incarnation bytea,p_key bytea,p_value bytea,p_bytes bigint) RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path FROM CURRENT AS $aux_ordered$
DECLARE
    key_length integer:=octet_length(p_key);
    terminal integer;
    parent_id bytea:=decode(repeat('00',32),'hex');
    label_bytes bytea;
    child bytea;
    terminal_parent bytea;
    terminal_label bytea;
    terminal_child bytea;
    affected bigint;
    inserted bigint;
    changed bigint:=0;
BEGIN
    IF key_length<1 OR key_length>{MAX_KEY_BYTES} THEN RAISE EXCEPTION 'ordered SQL key exceeds its declared layout'; END IF;
    terminal:=((key_length-1)/{RADIX_STRIDE})*{RADIX_STRIDE}+1;
    FOR key_offset IN 1..terminal BY {RADIX_STRIDE} LOOP
        label_bytes:=substring(p_key FROM key_offset FOR {RADIX_STRIDE});
        child:=sha256(parent_id||label_bytes);
        IF key_offset=terminal THEN terminal_parent:=parent_id;terminal_label:=label_bytes;terminal_child:=child; END IF;
        parent_id:=child;
    END LOOP;
    IF p_value IS NULL THEN
        DELETE FROM {edges} WHERE table_id=p_table AND incarnation=p_incarnation AND node_id=terminal_parent AND label=terminal_label AND is_leaf=1 AND full_key=p_key;
        GET DIAGNOSTICS affected=ROW_COUNT;
        IF affected=0 THEN RETURN 0; END IF;
        changed:=affected;
    ELSE
        INSERT INTO {edges}(table_id,incarnation,node_id,label,child_id,is_leaf,full_key,item_value,evaluated_bytes,reference_count)
        VALUES(p_table,p_incarnation,terminal_parent,terminal_label,terminal_child,1,p_key,p_value,p_bytes,1)
        ON CONFLICT(node_id,table_id,incarnation,label) DO NOTHING;
        GET DIAGNOSTICS inserted=ROW_COUNT;
        IF inserted=0 THEN
            UPDATE {edges} SET item_value=p_value,evaluated_bytes=p_bytes WHERE table_id=p_table AND incarnation=p_incarnation AND node_id=terminal_parent AND label=terminal_label AND child_id=terminal_child AND is_leaf=1 AND full_key=p_key;
            GET DIAGNOSTICS affected=ROW_COUNT;
            IF affected<>1 THEN RAISE EXCEPTION 'ordered SQL leaf identity differs'; END IF;
            RETURN affected;
        END IF;
        changed:=inserted;
    END IF;
    parent_id:=decode(repeat('00',32),'hex');
    FOR key_offset IN 1..(terminal-1) BY {RADIX_STRIDE} LOOP
        label_bytes:=substring(p_key FROM key_offset FOR {RADIX_STRIDE});
        child:=sha256(parent_id||label_bytes);
        IF p_value IS NULL THEN
            UPDATE {edges} SET reference_count=reference_count-1 WHERE table_id=p_table AND incarnation=p_incarnation AND node_id=parent_id AND label=label_bytes AND child_id=child AND is_leaf=0;
            GET DIAGNOSTICS affected=ROW_COUNT;
            IF affected<>1 THEN RAISE EXCEPTION 'ordered SQL ancestor identity differs'; END IF;
            changed:=changed+affected;
            DELETE FROM {edges} WHERE table_id=p_table AND incarnation=p_incarnation AND node_id=parent_id AND label=label_bytes AND reference_count=0;
        ELSE
            INSERT INTO {edges}(table_id,incarnation,node_id,label,child_id,is_leaf,full_key,item_value,evaluated_bytes,reference_count)
            VALUES(p_table,p_incarnation,parent_id,label_bytes,child,0,NULL,NULL,0,1)
            ON CONFLICT(node_id,table_id,incarnation,label) DO UPDATE SET reference_count={edges}.reference_count+1
            WHERE {edges}.child_id=excluded.child_id AND {edges}.is_leaf=0;
        END IF;
        GET DIAGNOSTICS affected=ROW_COUNT;
        IF p_value IS NOT NULL AND affected<>1 THEN RAISE EXCEPTION 'ordered SQL ancestor identity differs'; END IF;
        changed:=changed+affected;
        parent_id:=child;
    END LOOP;
    RETURN changed;
END
$aux_ordered$"#
    )
}
