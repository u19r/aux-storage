use crate::AttributeValue;

/// The rules for two literal `BETWEEN` bounds; `None` is a path operand. A
/// single literal bound is not checked: a mismatch with the stored value is
/// false.
pub(crate) fn validate_between_bounds(
    lower: Option<&AttributeValue>,
    upper: Option<&AttributeValue>,
    kind: impl std::fmt::Display,
) -> Result<(), String> {
    let (Some(lower), Some(upper)) = (lower, upper) else {
        return Ok(());
    };
    for operand in [lower, upper] {
        if !matches!(
            operand,
            AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_)
        ) {
            return Err(format!(
                "Invalid {kind}: Incorrect operand type for operator or function; operator or \
                 function: BETWEEN, operand type: {}",
                operand.variant_name()
            ));
        }
    }
    let rule = if std::mem::discriminant(lower) != std::mem::discriminant(upper) {
        "same data type for lower and upper bounds"
    } else if between_upper_is_less_than_lower(lower, upper) {
        "upper bound to be greater than or equal to lower bound"
    } else {
        return Ok(());
    };
    Err(format!(
        "Invalid {kind}: The BETWEEN operator requires {rule}; lower bound operand: {}, upper \
         bound operand: {}",
        dynamodb_attribute_value_display(lower),
        dynamodb_attribute_value_display(upper)
    ))
}

fn between_upper_is_less_than_lower(lower: &AttributeValue, upper: &AttributeValue) -> bool {
    match (lower, upper) {
        (AttributeValue::N(lower), AttributeValue::N(upper)) => {
            crate::compare_dynamodb_numbers(upper, lower).is_ok_and(std::cmp::Ordering::is_lt)
        }
        (AttributeValue::S(lower), AttributeValue::S(upper)) => upper < lower,
        (AttributeValue::B(lower), AttributeValue::B(upper)) => {
            match (
                crate::dynamodb_binary::decode_base64_string(lower),
                crate::dynamodb_binary::decode_base64_string(upper),
            ) {
                (Ok(lower), Ok(upper)) => upper < lower,
                _ => upper < lower,
            }
        }
        _ => false,
    }
}

pub(crate) fn dynamodb_attribute_value_display(value: &AttributeValue) -> String {
    match value {
        AttributeValue::S(value) => format!("AttributeValue: {{S:{value}}}"),
        AttributeValue::N(value) => format!("AttributeValue: {{N:{value}}}"),
        AttributeValue::B(value) => format!("AttributeValue: {{B:{value}}}"),
        AttributeValue::BOOL(value) => format!("AttributeValue: {{BOOL:{value}}}"),
        AttributeValue::NULL(value) => format!("AttributeValue: {{NULL:{value}}}"),
        AttributeValue::SS(values) => format!("AttributeValue: {{SS:{values:?}}}"),
        AttributeValue::NS(values) => format!("AttributeValue: {{NS:{values:?}}}"),
        AttributeValue::BS(values) => format!("AttributeValue: {{BS:{values:?}}}"),
        // BETWEEN only reports ordered scalar bounds, so documents never reach
        // this message.
        AttributeValue::L(values) => format!("AttributeValue: {{L:<{} elements>}}", values.len()),
        AttributeValue::M(values) => format!("AttributeValue: {{M:<{} entries>}}", values.len()),
    }
}
