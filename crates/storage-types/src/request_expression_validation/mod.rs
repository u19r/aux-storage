use std::{
    collections::HashSet,
    hash::{Hash, Hasher},
    sync::LazyLock,
};

use smallvec::SmallVec;

use crate::constants::{DYNAMODB_RESERVED_WORDS, MAX_EXPRESSION_SUBSTITUTION_BYTES};

pub(crate) mod expression_kind;
mod functions;
mod keys;
mod shape;
mod syntax;
mod update;
mod validation;

use expression_kind::ExpressionKind;
use functions::*;
#[cfg(test)]
pub(crate) use keys::is_dynamodb_reserved_word;
use keys::*;
pub(crate) use keys::{
    validate_expression_attribute_name_keys, validate_expression_attribute_value_keys,
};
use shape::*;
pub(crate) use syntax::validate_expression_syntax;
use update::*;
use validation::*;
pub(crate) use validation::{
    validate_expression_set, validate_expression_value_operands, validate_transact_expression_set,
    validation_message,
};

#[cfg(test)]
mod request_expression_validation_perf_tests;

#[cfg(test)]
mod functions_tests;

#[cfg(test)]
mod shape_tests;

#[cfg(test)]
mod expression_kind_tests;

#[cfg(test)]
mod syntax_tests;
