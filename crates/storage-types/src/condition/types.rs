/// One element of a document path. An expression attribute name always
/// resolves to exactly one `Name`, whatever characters its value contains.
#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub enum PathElement {
    Name(String),
    Index(usize),
}

/// A resolved document path; the first element is always a `Name`.
#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub struct AttributePath(smallvec::SmallVec<[PathElement; 1]>);

impl AttributePath {
    #[must_use]
    pub fn top(name: String) -> Self {
        Self(smallvec::smallvec![PathElement::Name(name)])
    }

    pub fn push(&mut self, element: PathElement) {
        self.0.push(element);
    }

    #[must_use]
    pub fn elements(&self) -> &[PathElement] {
        &self.0
    }

    /// The top-level attribute this path starts at.
    #[must_use]
    pub fn root(&self) -> &str {
        match self.0.first() {
            Some(PathElement::Name(name)) => name,
            _ => "",
        }
    }

    /// `Some(name)` when the path is exactly one top-level attribute.
    #[must_use]
    pub fn top_level(&self) -> Option<&str> {
        (self.0.len() == 1).then(|| self.root())
    }

    pub fn lookup<'a>(
        &self,
        item: &'a impl crate::AttributeValueLookup,
    ) -> Option<&'a crate::AttributeValue> {
        Self::lookup_elements(item, &self.0)
    }

    /// Find the container that owns the final element of this path.
    pub fn lookup_parent<'a>(
        &self,
        item: &'a impl crate::AttributeValueLookup,
    ) -> Option<&'a crate::AttributeValue> {
        let (_, parents) = self.0.split_last()?;
        Self::lookup_elements(item, parents)
    }

    fn lookup_elements<'a>(
        item: &'a impl crate::AttributeValueLookup,
        elements: &[PathElement],
    ) -> Option<&'a crate::AttributeValue> {
        use crate::projection_expression::{ProjectionSegment, lookup_document_path};

        lookup_document_path(
            item,
            elements.iter().map(|element| match element {
                PathElement::Name(name) => ProjectionSegment::Key(name),
                PathElement::Index(index) => ProjectionSegment::Index(*index),
            }),
        )
    }
}

impl std::fmt::Display for AttributePath {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (position, element) in self.0.iter().enumerate() {
            match element {
                PathElement::Name(name) if position == 0 => formatter.write_str(name)?,
                PathElement::Name(name) => write!(formatter, ".{name}")?,
                PathElement::Index(index) => write!(formatter, "[{index}]")?,
            }
        }
        Ok(())
    }
}

/// A path equals a name only when it is that one top-level attribute.
impl PartialEq<str> for AttributePath {
    fn eq(&self, other: &str) -> bool {
        self.top_level() == Some(other)
    }
}

impl PartialEq<AttributePath> for String {
    fn eq(&self, other: &AttributePath) -> bool {
        other == self.as_str()
    }
}

/// One side of a comparison, or one bound or list member.
#[derive(Clone, PartialEq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub enum Operand {
    Path(AttributePath),
    Value(crate::AttributeValue),
    Size(AttributePath),
}

#[derive(Clone, PartialEq)]
#[cfg_attr(any(test, feature = "test-support"), derive(Debug))]
pub enum Condition {
    NotExists {
        field: AttributePath,
    },
    Exists {
        field: AttributePath,
    },
    LessThan {
        field: AttributePath,
        value: crate::AttributeValue,
    },
    LessThanEqual {
        field: AttributePath,
        value: crate::AttributeValue,
    },
    GreaterThan {
        field: AttributePath,
        value: crate::AttributeValue,
    },
    GreaterThanEqual {
        field: AttributePath,
        value: crate::AttributeValue,
    },
    Equal {
        field: AttributePath,
        value: crate::AttributeValue,
    },
    NotEqual {
        field: AttributePath,
        value: crate::AttributeValue,
    },
    Between {
        field: AttributePath,
        min: crate::AttributeValue,
        max: crate::AttributeValue,
    },
    In {
        field: AttributePath,
        values: Vec<crate::AttributeValue>,
    },
    /// A comparison that is not between one path (or its size) and one literal:
    /// two paths, two literals, or two sizes. A missing operand makes it false,
    /// except `<>`, which is true.
    Compare {
        left: Operand,
        operator: ComparisonOperator,
        right: Operand,
    },
    Contains {
        field: AttributePath,
        value: crate::AttributeValue,
    },
    BeginsWith {
        field: AttributePath,
        prefix: crate::AttributeValue,
    },
    /// `contains` in any other form: a path second operand or a literal
    /// first operand.
    ContainsOperands {
        container: Operand,
        member: Operand,
    },
    /// `begins_with` in any other form than path and literal.
    BeginsWithOperands {
        value: Operand,
        prefix: Operand,
    },
    AttributeType {
        field: AttributePath,
        attribute_type: String,
    },
    /// `size(field) = operand`; `None` is a non-number operand.
    Size {
        field: AttributePath,
        size: Option<String>,
    },
    /// `size(field) <op> operand`; `None` is a non-number operand, which makes
    /// every operator false except `<>`.
    SizeCompare {
        field: AttributePath,
        operator: SizeComparison,
        size: Option<String>,
    },
    And {
        conditions: Vec<Condition>,
    },
    Or {
        conditions: Vec<Condition>,
    },
    Not {
        condition: Box<Condition>,
    },
}

impl Condition {
    pub fn visit_attribute_paths<'a>(&'a self, visit: &mut impl FnMut(&'a AttributePath)) {
        match self {
            Self::NotExists { field }
            | Self::Exists { field }
            | Self::LessThan { field, .. }
            | Self::LessThanEqual { field, .. }
            | Self::GreaterThan { field, .. }
            | Self::GreaterThanEqual { field, .. }
            | Self::Equal { field, .. }
            | Self::NotEqual { field, .. }
            | Self::Between { field, .. }
            | Self::In { field, .. }
            | Self::Contains { field, .. }
            | Self::BeginsWith { field, .. }
            | Self::AttributeType { field, .. }
            | Self::Size { field, .. }
            | Self::SizeCompare { field, .. } => visit(field),
            Self::Compare { left, right, .. }
            | Self::ContainsOperands {
                container: left,
                member: right,
            }
            | Self::BeginsWithOperands {
                value: left,
                prefix: right,
            } => {
                for operand in [left, right] {
                    if let Operand::Path(path) | Operand::Size(path) = operand {
                        visit(path);
                    }
                }
            }
            Self::And { conditions } | Self::Or { conditions } => {
                for condition in conditions {
                    condition.visit_attribute_paths(visit);
                }
            }
            Self::Not { condition } => condition.visit_attribute_paths(visit),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComparisonOperator {
    Equal,
    NotEqual,
    LessThan,
    LessThanEqual,
    GreaterThan,
    GreaterThanEqual,
}

/// Retains the public size-comparison name for existing expression callers.
pub type SizeComparison = ComparisonOperator;
