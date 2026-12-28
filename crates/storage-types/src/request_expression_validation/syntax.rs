//! One lexer and one grammar per expression kind. Grammar failures carry the
//! AWS `Syntax error; token: ..., near: ...` text. Runs before every other
//! expression rule; builds no AST.

use super::{
    ExpressionKind, FIRST_UPDATE_FUNCTION, FUNCTIONS, FunctionFacts, SmallVec,
    UpdateExpressionSection, is_dynamodb_reserved_word, is_expression_grammar_keyword,
    update_section_keyword, validation_message,
};
use crate::{
    expression_grammar::ExpressionGrammar,
    expression_tokens::{Lexer, Token, TokenKind},
    expression_usage::record_placeholder,
};

/// The offending token with what the `near` text needs: the previous token's
/// start and the following token's end. Compared by token position.
#[derive(Clone, Copy)]
struct SyntaxError {
    position: usize,
    token: Token,
    previous_start: Option<usize>,
    next_end: usize,
}

type SyntaxResult = Result<(), SyntaxError>;

/// Tokens can be replayed while resolving parenthesis ambiguity. The syntax
/// evidence stays in written order by observing each source token once.
#[derive(Clone, Copy)]
struct Cursor<'a> {
    lexer: Lexer<'a, false>,
    current: Token,
    next: Token,
    previous_start: Option<usize>,
    last_group: Option<(usize, usize)>,
    active_calls: u8,
    position: usize,
}

#[derive(Default)]
pub(super) struct SyntaxFacts<'a> {
    pub names: SmallVec<[&'a str; 8]>,
    pub values: SmallVec<[&'a str; 8]>,
    pub invalid_function_name: Option<&'a str>,
    pub functions: FunctionFacts,
    pub reserved_word: Option<&'a str>,
    pub index_spacing_error: Option<(char, &'a str)>,
    pub redundant_parentheses: bool,
    pub too_many_in_operands: Option<usize>,
    pub update_sections: SmallVec<[UpdateExpressionSection<'a>; 4]>,
}

struct Grammar<'a, 'facts> {
    source: &'a str,
    cursor: Cursor<'a>,
    facts: Option<&'facts mut SyntaxFacts<'a>>,
    kind: ExpressionKind,
    observed_through: usize,
    count_operators: bool,
    operators: usize,
    between_and_pending: bool,
    count_in_operands: bool,
    in_group: Option<(usize, usize)>,
    update_depth: usize,
    update_section_start: Option<(&'static str, usize)>,
}

impl<'a, 'facts> Grammar<'a, 'facts> {
    fn new(
        source: &'a str,
        kind: ExpressionKind,
        facts: Option<&'facts mut SyntaxFacts<'a>>,
    ) -> Self {
        let is_condition = matches!(
            kind,
            ExpressionKind::Condition | ExpressionKind::Filter | ExpressionKind::KeyCondition
        );
        let mut lexer = Lexer::<false>::new(source);
        let current = lexer.next_token(None);
        let next = if current.kind == TokenKind::Eof {
            current
        } else {
            lexer.next_token(None)
        };
        let count_in_operands =
            is_condition && source.len() > 2 * MAX_IN_OPERANDS && facts.is_some();
        Self {
            source,
            cursor: Cursor {
                lexer,
                current,
                next,
                previous_start: None,
                last_group: None,
                active_calls: 0,
                position: 0,
            },
            facts,
            kind,
            observed_through: 0,
            count_operators: is_condition && source.len() > MAX_EXPRESSION_OPERATORS,
            operators: 0,
            between_and_pending: false,
            // More than 100 arguments need at least 101 bytes and 100 commas.
            count_in_operands,
            in_group: None,
            update_depth: 0,
            update_section_start: None,
        }
    }

    fn advance(&mut self) {
        let token = self.cursor.current;
        if token.kind != TokenKind::Eof && token.end > self.observed_through {
            self.observed_through = token.end;
            if let Some(facts) = self.facts.as_deref_mut() {
                if token.kind == TokenKind::Ident
                    && self.cursor.next.kind != TokenKind::LeftParen
                    && facts.reserved_word.is_none()
                {
                    let word = self.cursor.lexer.text(token);
                    if !is_expression_grammar_keyword(word, self.kind)
                        && is_dynamodb_reserved_word(word)
                    {
                        facts.reserved_word = Some(word);
                    }
                } else {
                    record_placeholder(self.source, token, &mut facts.names, &mut facts.values);
                }
            }
            if self.count_in_operands {
                self.observe_in_group(token);
            }
            if self.count_operators {
                self.count_operator();
            }
            if self.kind == ExpressionKind::Update && self.facts.is_some() {
                self.observe_update_section(token);
            }
        }

        self.cursor.previous_start = Some(token.start);
        self.cursor.position += 1;
        self.cursor.current = self.cursor.next;
        if self.cursor.current.kind != TokenKind::Eof {
            self.cursor.next = self.cursor.lexer.next_token(None);
        }
    }

    fn observe_in_group(&mut self, token: Token) {
        if let Some((depth, count)) = &mut self.in_group {
            match token.kind {
                TokenKind::LeftParen => *depth += 1,
                TokenKind::Comma if *depth == 1 => *count += 1,
                TokenKind::RightParen if *depth == 1 => {
                    if *count > MAX_IN_OPERANDS
                        && let Some(facts) = &mut self.facts
                    {
                        facts.too_many_in_operands = Some(*count);
                        self.count_in_operands = false;
                    }
                    self.in_group = None;
                }
                TokenKind::RightParen if *depth > 1 => *depth -= 1,
                _ => {}
            }
        } else if token.kind == TokenKind::Ident
            && token.start > 0
            && self
                .source
                .as_bytes()
                .get(token.start - 1..token.end + 1)
                .is_some_and(|word| word.eq_ignore_ascii_case(b" IN "))
        {
            self.in_group = Some((0, 1));
        }
    }

    fn observe_update_section(&mut self, token: Token) {
        match token.kind {
            TokenKind::LeftParen | TokenKind::LeftBracket => self.update_depth += 1,
            TokenKind::RightParen | TokenKind::RightBracket => {
                self.update_depth = self.update_depth.saturating_sub(1);
            }
            TokenKind::Ident if self.update_depth == 0 => {
                if let Some(keyword) = update_section_keyword(self.cursor.lexer.text(token)) {
                    self.finish_update_section(token.start);
                    self.update_section_start = Some((keyword, token.end));
                }
            }
            _ => {}
        }
    }

    fn finish_update_section(&mut self, end: usize) {
        if let Some((keyword, start)) = self.update_section_start.take()
            && let Some(facts) = self.facts.as_deref_mut()
        {
            facts.update_sections.push(UpdateExpressionSection {
                keyword,
                body: self.source.get(start..end).unwrap_or_default().trim(),
            });
        }
    }

    fn count_operator(&mut self) {
        self.operators += match self.kind() {
            kind if kind.comparison().is_some() => 1,
            TokenKind::Ident if self.keyword("AND") => {
                usize::from(!std::mem::take(&mut self.between_and_pending))
            }
            TokenKind::Ident if self.keyword("BETWEEN") => {
                self.between_and_pending = true;
                1
            }
            TokenKind::Ident => usize::from(
                self.keyword("OR")
                    || self.keyword("NOT")
                    || self.keyword("IN")
                    || self.cursor.next.kind == TokenKind::LeftParen,
            ),
            _ => 0,
        };
    }

    fn error(&self) -> SyntaxError {
        SyntaxError {
            position: self.cursor.position,
            token: self.cursor.current,
            previous_start: self.cursor.previous_start,
            next_end: self.cursor.next.end,
        }
    }

    fn kind(&self) -> TokenKind {
        self.cursor.current.kind
    }

    fn keyword(&self, word: &str) -> bool {
        self.kind() == TokenKind::Ident
            && self.source.as_bytes()[self.cursor.current.start..self.cursor.current.end]
                .eq_ignore_ascii_case(word.as_bytes())
    }

    fn eat(&mut self, kind: TokenKind) -> SyntaxResult {
        if self.kind() == kind {
            self.advance();
            Ok(())
        } else {
            Err(self.error())
        }
    }

    fn eat_keyword(&mut self, word: &str) -> SyntaxResult {
        if self.keyword(word) {
            self.advance();
            Ok(())
        } else {
            Err(self.error())
        }
    }

    fn end(&mut self) -> SyntaxResult {
        self.eat(TokenKind::Eof)
    }

    fn path_name(&mut self) -> SyntaxResult {
        if !matches!(self.kind(), TokenKind::Ident | TokenKind::Name) {
            return Err(self.error());
        }
        self.advance();
        Ok(())
    }

    fn list_index(&mut self) -> SyntaxResult {
        let bracket = self.cursor.current.start;
        self.advance();
        let number = self.cursor.current;
        self.eat(TokenKind::Number)?;
        let close = self.cursor.current.start;
        self.eat(TokenKind::RightBracket)?;

        if let Some(facts) = self.facts.as_deref_mut()
            && facts.index_spacing_error.is_none()
        {
            // The grammar accepted the tokens, so gaps here contain ASCII
            // whitespace.
            if bracket + 1 != number.start {
                let blank = char::from(self.source.as_bytes()[bracket + 1]);
                facts.index_spacing_error =
                    Some((blank, self.source.get(bracket..).unwrap_or_default()));
            } else if number.end != close {
                let blank = char::from(self.source.as_bytes()[number.end]);
                facts.index_spacing_error = Some((blank, self.cursor.lexer.text(number)));
            }
        }
        Ok(())
    }

    fn operand_list<const UPDATE: bool>(
        &mut self,
        group: (usize, usize),
        call: Option<usize>,
    ) -> SyntaxResult {
        let call = call.filter(|rank| self.cursor.active_calls & (1 << rank) == 0);
        if let Some(rank) = call {
            self.cursor.active_calls |= 1 << rank;
        }
        self.operand::<UPDATE>()?;
        let mut count = 1;
        while self.kind() == TokenKind::Comma {
            self.advance();
            self.operand::<UPDATE>()?;
            count += 1;
        }
        let close = self.cursor.current.start;
        self.close_group(group)?;
        if let Some(rank) = call {
            self.cursor.active_calls &= !(1 << rank);
            if let Some(facts) = self.facts.as_deref_mut() {
                facts
                    .functions
                    .observe(rank, self.source, group.0, close, count);
            }
        }
        Ok(())
    }

    fn call_rank(&mut self) -> Option<usize> {
        let facts = self.facts.as_deref_mut()?;
        let token = self.cursor.current;
        let written = self.cursor.lexer.text(token);
        let rank = FUNCTIONS.iter().position(|(name, _)| {
            written
                .get(written.len().saturating_sub(name.len())..)
                .is_some_and(|suffix| suffix.eq_ignore_ascii_case(name))
        });
        if matches!(
            self.kind,
            ExpressionKind::Condition | ExpressionKind::Filter | ExpressionKind::Update
        ) && facts.invalid_function_name.is_none()
        {
            let recognized = FUNCTIONS.iter().any(|(name, _)| written == *name);
            if !recognized
                && !["AND", "OR", "NOT", "IN"]
                    .iter()
                    .any(|word| written.eq_ignore_ascii_case(word))
            {
                facts.invalid_function_name = Some(written);
            }
        }
        let rank = rank?;
        let name = FUNCTIONS[rank].0;
        if (rank >= FIRST_UPDATE_FUNCTION) == (self.kind == ExpressionKind::Update)
            && written.len() == name.len()
            && written != name
            && facts.invalid_function_name.is_none()
        {
            facts.invalid_function_name = Some(written);
        }
        (token.end == self.cursor.next.start).then_some(rank)
    }

    fn open_group(&mut self) -> Result<(usize, usize), SyntaxError> {
        let open = self.cursor.current.start;
        self.eat(TokenKind::LeftParen)?;
        Ok((open, self.cursor.current.start))
    }

    fn close_group(&mut self, (open, first_inside): (usize, usize)) -> SyntaxResult {
        let last_inside = self.cursor.previous_start;
        let close = self.cursor.current.start;
        self.eat(TokenKind::RightParen)?;
        if let Some(facts) = self.facts.as_deref_mut() {
            // An inner pair is redundant only when it occupies this whole
            // group.
            if let Some((inner_open, inner_close)) = self.cursor.last_group
                && inner_open == first_inside
                && Some(inner_close) == last_inside
            {
                facts.redundant_parentheses = true;
            }
            self.cursor.last_group = Some((open, close));
        }
        Ok(())
    }

    fn at_call(&self) -> bool {
        self.kind() == TokenKind::Ident && self.cursor.next.kind == TokenKind::LeftParen
    }

    // ---- Condition, Filter, KeyCondition ----

    fn condition(&mut self) -> SyntaxResult {
        self.parse_condition_chain::<false>()?;
        self.end()
    }

    fn operand<const UPDATE: bool>(&mut self) -> SyntaxResult {
        match self.kind() {
            TokenKind::Value => {
                self.advance();
                Ok(())
            }
            TokenKind::LeftParen => {
                let group = self.open_group()?;
                if UPDATE {
                    self.update_value()?;
                } else {
                    self.operand::<false>()?;
                }
                self.close_group(group)
            }
            TokenKind::Ident if self.at_call() => {
                let call = self.call_rank();
                self.advance();
                let group = self.open_group()?;
                self.operand_list::<UPDATE>(group, call)
            }
            _ => self.path(),
        }
    }

    fn at_comparison_tail(&self) -> bool {
        self.kind().comparison().is_some() || self.keyword("BETWEEN") || self.keyword("IN")
    }

    fn comparison(&mut self) -> SyntaxResult {
        self.operand::<false>()?;
        self.comparison_tail()
    }

    fn comparison_tail(&mut self) -> SyntaxResult {
        match self.kind() {
            kind if kind.comparison().is_some() => {
                self.advance();
                self.operand::<false>()
            }
            _ if self.keyword("BETWEEN") => {
                self.advance();
                self.operand::<false>()?;
                self.eat_keyword("AND")?;
                self.operand::<false>()
            }
            _ if self.keyword("IN") => {
                self.advance();
                let group = self.open_group()?;
                self.operand_list::<false>(group, None)
            }
            _ => Err(self.error()),
        }
    }

    // ---- Update ----

    fn update(&mut self) -> SyntaxResult {
        loop {
            if self.keyword("SET") {
                self.advance();
                self.set_action()?;
                while self.kind() == TokenKind::Comma {
                    self.advance();
                    self.set_action()?;
                }
            } else if self.keyword("REMOVE") {
                self.advance();
                self.path()?;
                while self.kind() == TokenKind::Comma {
                    self.advance();
                    self.path()?;
                }
            } else if self.keyword("ADD") || self.keyword("DELETE") {
                self.advance();
                self.path()?;
                self.eat(TokenKind::Value)?;
                while self.kind() == TokenKind::Comma {
                    self.advance();
                    self.path()?;
                    self.eat(TokenKind::Value)?;
                }
            } else {
                return Err(self.error());
            }
            if self.kind() == TokenKind::Eof {
                self.finish_update_section(self.source.len());
                return Ok(());
            }
        }
    }

    fn set_action(&mut self) -> SyntaxResult {
        self.path()?;
        self.eat(TokenKind::Equal)?;
        self.update_value()
    }

    /// `operand [('+' | '-') operand]`. A parenthesized group is a complete
    /// operand: an operator after it is a syntax error (`(a + :x) - :y`).
    fn update_value(&mut self) -> SyntaxResult {
        let grouped = self.kind() == TokenKind::LeftParen;
        self.operand::<true>()?;
        if !grouped && matches!(self.kind(), TokenKind::Plus | TokenKind::Minus) {
            self.advance();
            self.operand::<true>()?;
        }
        Ok(())
    }

    // ---- Projection ----

    fn projection(&mut self) -> SyntaxResult {
        self.path()?;
        while self.kind() == TokenKind::Comma {
            self.advance();
            self.path()?;
        }
        self.end()
    }
}

impl ExpressionGrammar for Grammar<'_, '_> {
    type Error = SyntaxError;
    type Condition = ();
    type Path = ();

    fn at(&self, kind: TokenKind) -> bool {
        match kind {
            TokenKind::And => self.keyword("AND"),
            TokenKind::Or => self.keyword("OR"),
            TokenKind::Not => self.keyword("NOT"),
            _ => self.kind() == kind,
        }
    }

    fn advance_token(&mut self) -> SyntaxResult {
        self.advance();
        Ok(())
    }

    fn negate((): ()) {}

    fn combine<const AND: bool>((): (), (): ()) {}

    fn path_root(&mut self) -> SyntaxResult {
        self.path_name()
    }

    fn path_member(&mut self, _path: &mut ()) -> SyntaxResult {
        self.path_name()
    }

    fn path_index(&mut self, _path: &mut ()) -> SyntaxResult {
        self.list_index()
    }

    /// `'(' condition ')'` or a comparison whose left operand may itself be
    /// parenthesized (`((#a)) = :v` is valid syntax). Both are tried; the
    /// failure that reached the later token is reported (first one on a tie).
    fn primary_condition(&mut self) -> SyntaxResult {
        if self.keyword("AND") || self.keyword("OR") {
            return Err(self.error());
        }
        if self.kind() == TokenKind::LeftParen {
            let start = self.cursor;
            let group = self.open_group()?;
            let grouped = self
                .parse_condition_chain::<false>()
                .and_then(|()| self.close_group(group));
            let Err(grouped_at) = grouped else {
                // `(size(a)) = :v`: the group was a parenthesized operand.
                if self.at_comparison_tail() {
                    let after_group = self.cursor;
                    self.cursor = start;
                    if self.comparison().is_err() {
                        self.cursor = after_group;
                    }
                }
                return Ok(());
            };
            self.cursor = start;
            let compared = self.comparison();
            let Err(compared_at) = compared else {
                return Ok(());
            };
            return Err(if compared_at.position > grouped_at.position {
                compared_at
            } else {
                grouped_at
            });
        }
        if self.at_call() {
            let call = self.call_rank();
            self.advance();
            let group = self.open_group()?;
            self.operand_list::<false>(group, call)?;
            if self.at_comparison_tail() {
                return self.comparison_tail();
            }
            return Ok(());
        }
        self.comparison()
    }
}

fn syntax_message(kind: ExpressionKind, source: &str, error: SyntaxError) -> String {
    let token = error.token;
    let token_text = if token.kind == TokenKind::Eof {
        "<EOF>"
    } else {
        source.get(token.start..token.end).unwrap_or_default()
    };
    let near_start = error.previous_start.unwrap_or(token.start);
    let near_end = if token.kind == TokenKind::Eof {
        token.end
    } else {
        error.next_end
    };
    let near = source.get(near_start..near_end).unwrap_or_default();
    format!("Invalid {kind}: Syntax error; token: \"{token_text}\", near: \"{near}\"")
}

/// First rule for every expression: empty input, then the grammar of `kind`.
/// A whitespace-only expression is a syntax error at `<EOF>`, not empty
/// (AWS probe P4).
pub(super) fn scan_expression_syntax<'a>(
    expression: &'a str,
    kind: ExpressionKind,
    prefixed: bool,
    facts: Option<&mut SyntaxFacts<'a>>,
) -> Result<(), String> {
    if expression.is_empty() {
        return Err(validation_message(
            format!("Invalid {kind}: The expression can not be empty;"),
            prefixed,
        ));
    }
    let mut grammar = Grammar::new(expression, kind, facts);
    let result = match kind {
        ExpressionKind::Condition | ExpressionKind::Filter | ExpressionKind::KeyCondition => {
            grammar.condition()
        }
        ExpressionKind::Update => grammar.update(),
        ExpressionKind::Projection => grammar.projection(),
    };
    result
        .map_err(|error| validation_message(syntax_message(kind, expression, error), prefixed))?;
    let count = grammar.operators;
    if count > MAX_EXPRESSION_OPERATORS {
        return Err(validation_message(
            format!(
                "Invalid {kind}: The expression contains too many operators; operator count: \
                 {count}"
            ),
            prefixed,
        ));
    }
    Ok(())
}

const MAX_EXPRESSION_OPERATORS: usize = 300;
const MAX_IN_OPERANDS: usize = 100;

pub(crate) fn validate_expression_syntax(
    expression: &str,
    kind: ExpressionKind,
    prefixed: bool,
) -> Result<(), String> {
    scan_expression_syntax(expression, kind, prefixed, None)
}
