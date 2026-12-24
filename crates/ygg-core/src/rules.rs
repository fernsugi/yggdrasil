//! A small expression language for escalation rules, for example
//! `cards_changed > 20 || branch == "policy"`.
//!
//! Rules are code, not AI: they give the same answer every time.

use crate::error::{Error, Result};
use std::collections::BTreeMap;
use std::fmt;

/// A value in a rule.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    /// A number.
    Num(f64),
    /// Text.
    Str(String),
    /// True or false.
    Bool(bool),
}

impl From<bool> for Value {
    fn from(b: bool) -> Self {
        Self::Bool(b)
    }
}
impl From<usize> for Value {
    fn from(n: usize) -> Self {
        Self::Num(n as f64)
    }
}
impl From<f64> for Value {
    fn from(n: f64) -> Self {
        Self::Num(n)
    }
}
impl From<&str> for Value {
    fn from(s: &str) -> Self {
        Self::Str(s.to_string())
    }
}
impl From<String> for Value {
    fn from(s: String) -> Self {
        Self::Str(s)
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Num(n) => write!(f, "{n}"),
            Self::Str(s) => write!(f, "{s:?}"),
            Self::Bool(b) => write!(f, "{b}"),
        }
    }
}

/// The facts about a change that rules can read.
pub type Facts = BTreeMap<String, Value>;

/// Names and example values of all facts the engine provides.
/// A rule that uses another name is rejected when the config is loaded.
pub fn known_facts() -> Facts {
    let mut f = Facts::new();
    for name in [
        "cards_added",
        "cards_changed",
        "updates",
        "status_changes",
        "duplicates",
        "conflicts",
        "deletions",
        "quarantines",
        "cards_moved",
        "nodes_added",
        "nodes_changed",
        "nodes_removed",
        "branches",
        "author_cards_7d",
    ] {
        f.insert(name.into(), Value::Num(0.0));
    }
    for name in [
        "config_changed",
        "top_level_changed",
        "injection_suspected",
        "strict",
        "unverified",
    ] {
        f.insert(name.into(), Value::Bool(false));
    }
    f.insert("source_trust".into(), Value::Num(1.0));
    for name in ["branch", "author", "kind", "team"] {
        f.insert(name.into(), Value::Str(String::new()));
    }
    f
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Num(f64),
    Str(String),
    Ident(String),
    Op(&'static str),
    LParen,
    RParen,
}

fn lex(src: &str) -> Result<Vec<Tok>> {
    let chars: Vec<char> = src.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '(' {
            out.push(Tok::LParen);
            i += 1;
        } else if c == ')' {
            out.push(Tok::RParen);
            i += 1;
        } else if c == '"' || c == '\'' {
            let mut s = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    Some(&q) if q == c => break,
                    Some(&ch) => s.push(ch),
                    None => {
                        return Err(Error::invalid(format!("rule {src:?}: text is not closed")));
                    }
                }
                i += 1;
            }
            i += 1;
            out.push(Tok::Str(s));
        } else if c.is_ascii_digit() {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            let text: String = chars[start..i].iter().collect();
            let n = text
                .parse()
                .map_err(|_| Error::invalid(format!("rule {src:?}: bad number {text:?}")))?;
            out.push(Tok::Num(n));
        } else if c.is_ascii_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            out.push(match word.as_str() {
                "and" => Tok::Op("&&"),
                "or" => Tok::Op("||"),
                "not" => Tok::Op("!"),
                _ => Tok::Ident(word),
            });
        } else {
            let two: String = chars[i..chars.len().min(i + 2)].iter().collect();
            let op = ["==", "!=", ">=", "<=", "&&", "||"]
                .into_iter()
                .find(|o| *o == two);
            if let Some(op) = op {
                out.push(Tok::Op(op));
                i += 2;
            } else if let Some(op) = [">", "<", "!"].into_iter().find(|o| o.starts_with(c)) {
                out.push(Tok::Op(op));
                i += 1;
            } else {
                return Err(Error::invalid(format!(
                    "rule {src:?}: unexpected character {c:?}"
                )));
            }
        }
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq)]
enum Node {
    Lit(Value),
    Fact(String),
    Not(Box<Node>),
    Bin(&'static str, Box<Node>, Box<Node>),
}

/// A parsed rule condition.
#[derive(Clone, Debug, PartialEq)]
pub struct Expr {
    src: String,
    root: Node,
}

struct Parser<'a> {
    src: &'a str,
    toks: Vec<Tok>,
    pos: usize,
}

impl Parser<'_> {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }
    fn eat_op(&mut self, ops: &[&'static str]) -> Option<&'static str> {
        if let Some(Tok::Op(op)) = self.peek()
            && ops.contains(op)
        {
            let op = *op;
            self.pos += 1;
            return Some(op);
        }
        None
    }
    fn err(&self, what: &str) -> Error {
        Error::invalid(format!("rule {:?}: {what}", self.src))
    }
    fn or(&mut self) -> Result<Node> {
        let mut left = self.and()?;
        while let Some(op) = self.eat_op(&["||"]) {
            left = Node::Bin(op, Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }
    fn and(&mut self) -> Result<Node> {
        let mut left = self.not()?;
        while let Some(op) = self.eat_op(&["&&"]) {
            left = Node::Bin(op, Box::new(left), Box::new(self.not()?));
        }
        Ok(left)
    }
    fn not(&mut self) -> Result<Node> {
        if self.eat_op(&["!"]).is_some() {
            return Ok(Node::Not(Box::new(self.not()?)));
        }
        self.cmp()
    }
    fn cmp(&mut self) -> Result<Node> {
        let left = self.term()?;
        if let Some(op) = self.eat_op(&["==", "!=", ">=", "<=", ">", "<"]) {
            return Ok(Node::Bin(op, Box::new(left), Box::new(self.term()?)));
        }
        Ok(left)
    }
    fn term(&mut self) -> Result<Node> {
        let tok = self
            .peek()
            .cloned()
            .ok_or_else(|| self.err("ends too early"))?;
        self.pos += 1;
        match tok {
            Tok::Num(n) => Ok(Node::Lit(Value::Num(n))),
            Tok::Str(s) => Ok(Node::Lit(Value::Str(s))),
            Tok::Ident(w) if w == "true" => Ok(Node::Lit(Value::Bool(true))),
            Tok::Ident(w) if w == "false" => Ok(Node::Lit(Value::Bool(false))),
            Tok::Ident(w) => Ok(Node::Fact(w)),
            Tok::LParen => {
                let inner = self.or()?;
                match self.peek() {
                    Some(Tok::RParen) => {
                        self.pos += 1;
                        Ok(inner)
                    }
                    _ => Err(self.err("missing ')'")),
                }
            }
            other => Err(self.err(&format!("unexpected {other:?}"))),
        }
    }
}

impl Expr {
    /// Parse a condition.
    pub fn parse(src: &str) -> Result<Self> {
        let mut p = Parser {
            src,
            toks: lex(src)?,
            pos: 0,
        };
        let root = p.or()?;
        if p.pos != p.toks.len() {
            return Err(p.err("extra text after the condition"));
        }
        Ok(Self {
            src: src.to_string(),
            root,
        })
    }

    /// The source text.
    pub fn source(&self) -> &str {
        &self.src
    }

    /// Evaluate against facts. A condition must give true or false.
    pub fn eval(&self, facts: &Facts) -> Result<bool> {
        match eval(&self.root, facts)
            .map_err(|e| Error::invalid(format!("rule {:?}: {e}", self.src)))?
        {
            Value::Bool(b) => Ok(b),
            other => Err(Error::invalid(format!(
                "rule {:?}: gives {other}, not true or false",
                self.src
            ))),
        }
    }

    /// Check the condition against the known facts: names and types.
    pub fn check(&self) -> Result<()> {
        self.eval(&known_facts()).map(|_| ())
    }
}

fn eval(node: &Node, facts: &Facts) -> std::result::Result<Value, String> {
    Ok(match node {
        Node::Lit(v) => v.clone(),
        Node::Fact(name) => facts
            .get(name)
            .cloned()
            .ok_or_else(|| format!("unknown fact {name:?}"))?,
        Node::Not(inner) => match eval(inner, facts)? {
            Value::Bool(b) => Value::Bool(!b),
            other => return Err(format!("'!' needs true or false, got {other}")),
        },
        Node::Bin(op, l, r) => {
            let (a, b) = (eval(l, facts)?, eval(r, facts)?);
            match (*op, &a, &b) {
                ("&&", Value::Bool(x), Value::Bool(y)) => Value::Bool(*x && *y),
                ("||", Value::Bool(x), Value::Bool(y)) => Value::Bool(*x || *y),
                ("==", _, _) if same_type(&a, &b) => Value::Bool(a == b),
                ("!=", _, _) if same_type(&a, &b) => Value::Bool(a != b),
                (">", Value::Num(x), Value::Num(y)) => Value::Bool(x > y),
                (">=", Value::Num(x), Value::Num(y)) => Value::Bool(x >= y),
                ("<", Value::Num(x), Value::Num(y)) => Value::Bool(x < y),
                ("<=", Value::Num(x), Value::Num(y)) => Value::Bool(x <= y),
                _ => return Err(format!("cannot apply {op} to {a} and {b}")),
            }
        }
    })
}

fn same_type(a: &Value, b: &Value) -> bool {
    std::mem::discriminant(a) == std::mem::discriminant(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts() -> Facts {
        let mut f = known_facts();
        f.insert("cards_changed".into(), 25usize.into());
        f.insert("branch".into(), "policy".into());
        f.insert("config_changed".into(), true.into());
        f.insert("source_trust".into(), 0.4.into());
        f
    }

    #[test]
    fn design_log_examples() {
        assert!(
            Expr::parse(r#"branch == "policy""#)
                .unwrap()
                .eval(&facts())
                .unwrap()
        );
        assert!(
            Expr::parse("cards_changed > 20")
                .unwrap()
                .eval(&facts())
                .unwrap()
        );
        assert!(
            !Expr::parse("cards_changed > 30")
                .unwrap()
                .eval(&facts())
                .unwrap()
        );
    }

    #[test]
    fn logic_and_precedence() {
        let t = |s: &str| Expr::parse(s).unwrap().eval(&facts()).unwrap();
        assert!(t("config_changed"));
        assert!(t("!strict && config_changed"));
        assert!(t("strict || cards_changed >= 25 && source_trust < 0.5"));
        assert!(!t("(strict || cards_changed >= 25) && source_trust > 0.5"));
        assert!(t("not strict and branch != 'eng' or false"));
        assert!(t("cards_changed == 25"));
    }

    #[test]
    fn errors_are_clear() {
        assert!(Expr::parse("cards_changed >").is_err());
        assert!(Expr::parse("(strict").is_err());
        assert!(Expr::parse("strict strict").is_err());
        assert!(Expr::parse("a $ b").is_err());
        assert!(Expr::parse("'open").is_err());
        // Unknown fact names and type errors are caught by check().
        assert!(Expr::parse("card_changed > 2").unwrap().check().is_err());
        assert!(Expr::parse("branch > 2").unwrap().check().is_err());
        assert!(Expr::parse("cards_changed").unwrap().check().is_err());
        assert!(
            Expr::parse("cards_changed > 2 && strict")
                .unwrap()
                .check()
                .is_ok()
        );
    }
}
