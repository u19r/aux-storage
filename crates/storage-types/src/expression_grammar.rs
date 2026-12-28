//! Shared grammar rules for condition validation and executable compilation.

use crate::expression_tokens::TokenKind;

pub(crate) trait ExpressionGrammar {
    type Error;
    type Condition;
    type Path;

    fn at(&self, kind: TokenKind) -> bool;
    fn advance_token(&mut self) -> Result<(), Self::Error>;
    fn primary_condition(&mut self) -> Result<Self::Condition, Self::Error>;
    fn negate(condition: Self::Condition) -> Self::Condition;
    fn combine<const AND: bool>(left: Self::Condition, right: Self::Condition) -> Self::Condition;
    fn path_root(&mut self) -> Result<Self::Path, Self::Error>;
    fn path_member(&mut self, path: &mut Self::Path) -> Result<(), Self::Error>;
    fn path_index(&mut self, path: &mut Self::Path) -> Result<(), Self::Error>;

    fn parse_condition_chain<const AND: bool>(&mut self) -> Result<Self::Condition, Self::Error> {
        let child = |parser: &mut Self| {
            if AND {
                parser.parse_negation()
            } else {
                parser.parse_condition_chain::<true>()
            }
        };
        let connective = if AND { TokenKind::And } else { TokenKind::Or };
        let mut left = child(self)?;
        while self.at(connective) {
            self.advance_token()?;
            left = Self::combine::<AND>(left, child(self)?);
        }
        Ok(left)
    }

    fn parse_negation(&mut self) -> Result<Self::Condition, Self::Error> {
        if self.at(TokenKind::Not) {
            self.advance_token()?;
            return self.parse_negation().map(Self::negate);
        }
        self.primary_condition()
    }

    fn path(&mut self) -> Result<Self::Path, Self::Error> {
        let mut path = self.path_root()?;
        loop {
            if self.at(TokenKind::Dot) {
                self.advance_token()?;
                self.path_member(&mut path)?;
            } else if self.at(TokenKind::LeftBracket) {
                self.path_index(&mut path)?;
            } else {
                return Ok(path);
            }
        }
    }
}
