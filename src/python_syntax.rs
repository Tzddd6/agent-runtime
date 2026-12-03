use rustpython_parser::{Parse, ast};
use serde_json::{Value, json};
use std::collections::VecDeque;

enum Item<'a> {
    Statement(&'a ast::Stmt),
    Handler(&'a ast::ExceptHandler),
    Case(&'a ast::MatchCase),
}

pub fn inspect(source: &str) -> Result<Value, ()> {
    let program = ast::Suite::parse(source, "<source>").map_err(|_| ())?;
    let mut queue: VecDeque<_> = program.iter().map(Item::Statement).collect();
    let mut functions = Vec::new();
    let mut classes = Vec::new();
    while let Some(item) = queue.pop_front() {
        match item {
            Item::Handler(ast::ExceptHandler::ExceptHandler(handler)) => {
                queue.extend(handler.body.iter().map(Item::Statement))
            }
            Item::Case(case) => queue.extend(case.body.iter().map(Item::Statement)),
            Item::Statement(statement) => match statement {
                ast::Stmt::FunctionDef(node) => {
                    functions.push(node.name.to_string());
                    queue.extend(node.body.iter().map(Item::Statement));
                }
                ast::Stmt::AsyncFunctionDef(node) => {
                    queue.extend(node.body.iter().map(Item::Statement))
                }
                ast::Stmt::ClassDef(node) => {
                    classes.push(node.name.to_string());
                    queue.extend(node.body.iter().map(Item::Statement));
                }
                ast::Stmt::For(node) => {
                    queue.extend(node.body.iter().map(Item::Statement));
                    queue.extend(node.orelse.iter().map(Item::Statement));
                }
                ast::Stmt::AsyncFor(node) => {
                    queue.extend(node.body.iter().map(Item::Statement));
                    queue.extend(node.orelse.iter().map(Item::Statement));
                }
                ast::Stmt::While(node) => {
                    queue.extend(node.body.iter().map(Item::Statement));
                    queue.extend(node.orelse.iter().map(Item::Statement));
                }
                ast::Stmt::If(node) => {
                    queue.extend(node.body.iter().map(Item::Statement));
                    queue.extend(node.orelse.iter().map(Item::Statement));
                }
                ast::Stmt::With(node) => queue.extend(node.body.iter().map(Item::Statement)),
                ast::Stmt::AsyncWith(node) => queue.extend(node.body.iter().map(Item::Statement)),
                ast::Stmt::Match(node) => queue.extend(node.cases.iter().map(Item::Case)),
                ast::Stmt::Try(node) => {
                    queue.extend(node.body.iter().map(Item::Statement));
                    queue.extend(node.handlers.iter().map(Item::Handler));
                    queue.extend(node.orelse.iter().map(Item::Statement));
                    queue.extend(node.finalbody.iter().map(Item::Statement));
                }
                ast::Stmt::TryStar(node) => {
                    queue.extend(node.body.iter().map(Item::Statement));
                    queue.extend(node.handlers.iter().map(Item::Handler));
                    queue.extend(node.orelse.iter().map(Item::Statement));
                    queue.extend(node.finalbody.iter().map(Item::Statement));
                }
                _ => {}
            },
        }
    }
    Ok(json!({"valid":true,"functions":functions,"classes":classes}))
}
