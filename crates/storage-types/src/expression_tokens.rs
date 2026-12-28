//! Borrowed source tokens shared by request syntax validation and condition
//! compilation. Request syntax follows DynamoDB's ASCII grammar. Direct
//! condition callers also accept Unicode names, quoted strings, signed numbers
//! and bare placeholders.

use crate::condition::SizeComparison;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum TokenKind {
    String,
    UnterminatedString,
    Ident,
    Name,
    Value,
    Number,
    And,
    Or,
    Not,
    Between,
    In,
    AttributeExists,
    AttributeNotExists,
    AttributeType,
    BeginsWith,
    Contains,
    Size,
    Equal,
    NotEqual,
    LessThan,
    LessThanEqual,
    GreaterThan,
    GreaterThanEqual,
    LeftParen,
    RightParen,
    LeftBracket,
    RightBracket,
    Comma,
    Dot,
    Plus,
    Minus,
    Invalid,
    Eof,
}

impl TokenKind {
    pub(crate) fn comparison(self) -> Option<SizeComparison> {
        Some(match self {
            Self::Equal => SizeComparison::Equal,
            Self::NotEqual => SizeComparison::NotEqual,
            Self::LessThan => SizeComparison::LessThan,
            Self::LessThanEqual => SizeComparison::LessThanEqual,
            Self::GreaterThan => SizeComparison::GreaterThan,
            Self::GreaterThanEqual => SizeComparison::GreaterThanEqual,
            _ => return None,
        })
    }

    fn condition_word(text: &str) -> Self {
        if text.eq_ignore_ascii_case("AND") {
            Self::And
        } else if text.eq_ignore_ascii_case("OR") {
            Self::Or
        } else if text.eq_ignore_ascii_case("NOT") {
            Self::Not
        } else if text.eq_ignore_ascii_case("BETWEEN") {
            Self::Between
        } else if text.eq_ignore_ascii_case("IN") {
            Self::In
        } else {
            match text {
                "attribute_exists" => Self::AttributeExists,
                "attribute_not_exists" => Self::AttributeNotExists,
                "attribute_type" => Self::AttributeType,
                "begins_with" => Self::BeginsWith,
                "contains" => Self::Contains,
                "size" => Self::Size,
                _ => Self::Ident,
            }
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Token {
    pub(crate) kind: TokenKind,
    pub(crate) start: usize,
    pub(crate) end: usize,
}

pub(crate) fn is_word_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// On-demand tokens of `source`; after the last real token it yields `Eof`
/// forever. The dialect is fixed per caller so the request scanner uses
/// the ASCII path without a mode check. `Eof` starts directly after the last
/// real token and ends at the end of `source`, so trailing whitespace is part
/// of the `near` text of an `<EOF>` error (AWS probe P4/P5).
#[derive(Clone, Copy, Debug)]
pub(crate) struct Lexer<'a, const CONDITION_DIALECT: bool, const QUOTES: bool = false> {
    source: &'a str,
    at: usize,
    last_end: usize,
}

impl<'a, const CONDITION_DIALECT: bool, const QUOTES: bool> Lexer<'a, CONDITION_DIALECT, QUOTES> {
    pub(crate) fn new(source: &'a str) -> Self {
        Self {
            source,
            at: 0,
            last_end: 0,
        }
    }

    pub(crate) fn text(&self, token: Token) -> &'a str {
        self.source.get(token.start..token.end).unwrap_or_default()
    }

    fn word_end(&self, mut at: usize) -> usize {
        if !CONDITION_DIALECT {
            let bytes = self.source.as_bytes();
            while at < bytes.len() && is_word_byte(bytes[at]) {
                at += 1;
            }
        } else {
            while let Some(ch) = char_at(self.source, at) {
                if !ch.is_alphanumeric() && ch != '_' {
                    break;
                }
                at += ch.len_utf8();
            }
        }
        at
    }

    /// `literal` receives decoded string contents during the same source walk.
    /// Request syntax passes `None` and never allocates or accepts literals.
    pub(crate) fn next_token(&mut self, mut literal: Option<&mut String>) -> Token {
        let source = self.source;
        let bytes = source.as_bytes();
        let mut at = self.at;
        while at < bytes.len() {
            if bytes[at].is_ascii_whitespace() {
                at += 1;
            } else if CONDITION_DIALECT {
                let ch = char_at(source, at).unwrap_or_default();
                if !ch.is_whitespace() {
                    break;
                }
                at += ch.len_utf8();
            } else {
                break;
            }
        }
        if at >= bytes.len() {
            self.at = bytes.len();
            return Token {
                kind: TokenKind::Eof,
                start: self.last_end,
                end: bytes.len(),
            };
        }
        let byte = bytes[at];
        let start = at;
        let kind = match byte {
            b'\'' | b'"' if CONDITION_DIALECT || QUOTES => {
                at += 1;
                let mut closed = false;
                while at < bytes.len() {
                    let ch = char_at(source, at).unwrap_or_default();
                    at += ch.len_utf8();
                    if ch == char::from(byte) {
                        closed = true;
                        break;
                    }
                    if ch == '\\' && at < bytes.len() {
                        let escaped = char_at(source, at).unwrap_or_default();
                        at += escaped.len_utf8();
                        if let Some(value) = literal.as_mut() {
                            match escaped {
                                'n' => value.push('\n'),
                                't' => value.push('\t'),
                                'r' => value.push('\r'),
                                '\\' | '\'' | '"' => value.push(escaped),
                                _ => {
                                    value.push('\\');
                                    value.push(escaped);
                                }
                            }
                        }
                    } else if let Some(value) = literal.as_mut() {
                        value.push(ch);
                    }
                }
                if closed {
                    TokenKind::String
                } else {
                    TokenKind::UnterminatedString
                }
            }
            b'-' | b'0'..=b'9' if CONDITION_DIALECT => {
                at += 1;
                while at < bytes.len()
                    && (bytes[at].is_ascii_digit() || matches!(bytes[at], b'.' | b'-' | b'+'))
                {
                    at += 1;
                }
                TokenKind::Number
            }
            _ if CONDITION_DIALECT && char_at(source, at).is_some_and(char::is_alphabetic) => {
                at = self.word_end(at);
                TokenKind::Ident
            }
            b'_' if CONDITION_DIALECT => {
                at += 1;
                TokenKind::Invalid
            }
            b'#' | b':' => {
                let end = self.word_end(at + 1);
                if end == at + 1 && !CONDITION_DIALECT {
                    at += 1;
                    TokenKind::Invalid
                } else {
                    at = end;
                    if byte == b'#' {
                        TokenKind::Name
                    } else {
                        TokenKind::Value
                    }
                }
            }
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                at += 1;
                while at < bytes.len() && is_word_byte(bytes[at]) {
                    at += 1;
                }
                TokenKind::Ident
            }
            // DynamoDB reads a leading zero as a whole number: `00` is two.
            b'0' => {
                at += 1;
                TokenKind::Number
            }
            b'1'..=b'9' => {
                while at < bytes.len() && bytes[at].is_ascii_digit() {
                    at += 1;
                }
                TokenKind::Number
            }
            b'<' => {
                at += 1;
                match bytes.get(at) {
                    Some(b'>') => {
                        at += 1;
                        TokenKind::NotEqual
                    }
                    Some(b'=') => {
                        at += 1;
                        TokenKind::LessThanEqual
                    }
                    _ => TokenKind::LessThan,
                }
            }
            b'>' => {
                at += 1;
                if bytes.get(at) == Some(&b'=') {
                    at += 1;
                    TokenKind::GreaterThanEqual
                } else {
                    TokenKind::GreaterThan
                }
            }
            _ => {
                at += 1;
                match byte {
                    b'=' => TokenKind::Equal,
                    b'(' => TokenKind::LeftParen,
                    b')' => TokenKind::RightParen,
                    b'[' => TokenKind::LeftBracket,
                    b']' => TokenKind::RightBracket,
                    b',' => TokenKind::Comma,
                    b'.' => TokenKind::Dot,
                    b'+' => TokenKind::Plus,
                    b'-' => TokenKind::Minus,
                    _ => {
                        // One whole UTF-8 character.
                        while at < bytes.len() && !source.is_char_boundary(at) {
                            at += 1;
                        }
                        TokenKind::Invalid
                    }
                }
            }
        };
        self.at = at;
        self.last_end = at;
        Token {
            kind: if CONDITION_DIALECT && kind == TokenKind::Ident {
                TokenKind::condition_word(source.get(start..at).unwrap_or_default())
            } else {
                kind
            },
            start,
            end: at,
        }
    }
}

fn char_at(source: &str, at: usize) -> Option<char> {
    source.get(at..)?.chars().next()
}
