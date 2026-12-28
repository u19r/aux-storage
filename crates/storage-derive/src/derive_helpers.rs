use syn::{Data, DeriveInput, Fields, Type};

pub(crate) fn struct_has_timestamp_millis_field(input_ast: &DeriveInput, field_name: &str) -> bool {
    let Data::Struct(data_struct) = &input_ast.data else {
        return false;
    };
    let Fields::Named(fields) = &data_struct.fields else {
        return false;
    };
    fields.named.iter().any(|field| {
        field
            .ident
            .as_ref()
            .is_some_and(|ident| ident == field_name)
            && type_is_timestamp_millis(&field.ty)
    })
}
pub(crate) fn type_is_timestamp_millis(ty: &Type) -> bool {
    let Type::Path(path) = ty else {
        return false;
    };
    path.path
        .segments
        .last()
        .is_some_and(|segment| segment.ident == "TimestampMillis")
}

/// Rejects persisted entity fields that hold an instant in anything other
/// than unix milliseconds (`TimestampMillis`). Only the table TTL field `ttl`
/// may hold epoch seconds.
pub(crate) fn validate_persisted_time_fields(input_ast: &DeriveInput) -> Result<(), syn::Error> {
    let Data::Struct(data_struct) = &input_ast.data else {
        return Ok(());
    };
    let Fields::Named(fields) = &data_struct.fields else {
        return Ok(());
    };
    for field in &fields.named {
        let Some(ident) = field.ident.as_ref() else {
            continue;
        };
        let name = ident.to_string();
        if let Some(problem) = persisted_time_field_problem(&name, &field.ty) {
            return Err(syn::Error::new_spanned(
                field,
                format!(
                    "persisted field `{name}` {problem}; store instants as \
                     storage::types::TimestampMillis under a unit-free name"
                ),
            ));
        }
    }
    Ok(())
}

fn persisted_time_field_problem(name: &str, ty: &Type) -> Option<&'static str> {
    if type_mentions(ty, "Timestamp") {
        return Some("is a jiff::Timestamp, which is stored as text");
    }
    if name != "ttl"
        && (type_mentions(ty, "TimestampSeconds")
            || type_mentions(ty, "TimestampSecondsFractional"))
    {
        return Some("holds epoch seconds, which only the table TTL field `ttl` may hold");
    }
    if name == "ttl_at" || name == "e_at" {
        return Some("uses a reserved attribute name");
    }
    if ["_at_ms", "_at_millis", "_until_ms"]
        .iter()
        .any(|suffix| name.ends_with(suffix))
    {
        return Some("carries a unit in its name");
    }
    let instant_name = name.ends_with("_at") || name.ends_with("_until");
    if instant_name && is_bare_scalar(ty, &["i64", "u64", "i32", "u32", "String"]) {
        return Some("is a raw integer or string instant");
    }
    None
}

fn type_mentions(ty: &Type, ident: &str) -> bool {
    let Type::Path(path) = ty else {
        return false;
    };
    path.path.segments.iter().any(|segment| {
        segment.ident == ident
            || match &segment.arguments {
                syn::PathArguments::AngleBracketed(arguments) => {
                    arguments.args.iter().any(|argument| match argument {
                        syn::GenericArgument::Type(inner) => type_mentions(inner, ident),
                        _ => false,
                    })
                }
                _ => false,
            }
    })
}

fn is_bare_scalar(ty: &Type, scalars: &[&str]) -> bool {
    let Type::Path(path) = ty else {
        return false;
    };
    let Some(segment) = path.path.segments.last() else {
        return false;
    };
    if segment.ident == "Option"
        && let syn::PathArguments::AngleBracketed(arguments) = &segment.arguments
        && let Some(syn::GenericArgument::Type(inner)) = arguments.args.first()
    {
        return is_bare_scalar(inner, scalars);
    }
    path.path.segments.len() == 1 && scalars.iter().any(|scalar| segment.ident == scalar)
}
