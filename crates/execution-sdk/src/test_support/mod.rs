//! Runs `fixtures/handler-programs.json` against any `Executions`.

mod handler_program;
mod program_scenario;

pub use program_scenario::run_handler_programs;
