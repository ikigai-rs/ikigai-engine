//! A script of REPL lines (`.iki`, ledger #2485): comments, a shebang, declared parameters
//! and stop-on-error, through [`Engine::eval`] and [`Engine::run_script`].
//!
//! Not feature-gated: running a script needs no plan reader, so a wasm host has it too.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use ikigai_core::{
    ArgSpec, Description, EndpointSpace, Error, Exact, FnEndpoint, Invocation, Kernel,
    MetaRenderer, ReprType, Representation, Verb,
};
use ikigai_engine::{Action, Engine, ScriptRun};

/// The engine routes a positional value by the target's contract, read as JSON Meta.
struct JsonRenderer;
impl MetaRenderer for JsonRenderer {
    fn render(
        &self,
        description: &Description,
        _target: &ReprType,
    ) -> ikigai_core::Result<Representation> {
        Ok(Representation::new(
            ReprType::new("application/json"),
            serde_json::to_vec(description).expect("serialize description"),
        ))
    }
}

type Log = Arc<Mutex<Vec<String>>>;

/// `urn:text:upper` upper-cases `in`, `urn:t:fail` always fails, and `urn:t:mark` records
/// its `in`, so a test can see which lines ran. `urn:t:inner.iki` is a stored script
/// ([`INNER`]) and `urn:t:loop.iki` one that runs itself.
fn engine() -> (Engine, Log) {
    let log: Log = Arc::default();
    let marks = Arc::clone(&log);
    let text = |name: &str| {
        Description::new(name)
            .verb(Verb::Source)
            .input(ArgSpec::new("in").summary("the text"))
            .output("text/plain")
    };
    let space = EndpointSpace::new()
        .bind(
            Exact::new("urn:lisp:eval"),
            FnEndpoint::new("lisp", |inv: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    inv.inline_str("in")?.as_bytes().to_vec(),
                ))
            })
            .with_description(text("lisp")),
        )
        .bind(
            Exact::new("urn:text:upper"),
            FnEndpoint::new("upper", |inv: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    inv.inline_str("in")?.to_uppercase().into_bytes(),
                ))
            })
            .with_description(text("upper")),
        )
        .bind(
            Exact::new("urn:t:mark"),
            FnEndpoint::new("mark", move |inv: &Invocation<'_>| {
                let value = inv.inline_str("in")?.to_string();
                marks.lock().expect("log").push(value.clone());
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    value.into_bytes(),
                ))
            })
            .with_description(text("mark")),
        )
        .bind(
            Exact::new("urn:t:inner.iki"),
            FnEndpoint::new("inner", |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    INNER.as_bytes().to_vec(),
                ))
            }),
        )
        .bind(
            Exact::new("urn:t:block.iki"),
            FnEndpoint::new("block", |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b":lisp\n(+ 1\n\n 2)\n:end\nsource urn:t:mark in=after\n".to_vec(),
                ))
            }),
        )
        .bind(
            Exact::new("urn:t:cancel.iki"),
            FnEndpoint::new("cancel", |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b":lisp\n(discard)\n:lisp\nsource urn:t:mark in=after\n".to_vec(),
                ))
            }),
        )
        .bind(
            Exact::new("urn:t:bad-block.iki"),
            FnEndpoint::new("bad block", |_: &Invocation<'_>| {
                let text = ":lisp\n(unfinished)\n";
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    text.as_bytes().to_vec(),
                ))
            }),
        )
        .bind(
            Exact::new("urn:t:extra-end.iki"),
            FnEndpoint::new("extra end", |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b":end\n".to_vec(),
                ))
            }),
        )
        .bind(
            Exact::new("urn:t:bad-mode.iki"),
            FnEndpoint::new("bad mode", |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b":lisp extra\n".to_vec(),
                ))
            }),
        )
        .bind(
            Exact::new("urn:t:loop.iki"),
            FnEndpoint::new("loop", |_: &Invocation<'_>| {
                Ok(Representation::new(
                    ReprType::new("text/plain"),
                    b"script urn:t:loop.iki\n".to_vec(),
                ))
            }),
        )
        .bind(
            Exact::new("urn:t:fail"),
            FnEndpoint::new("fail", |_: &Invocation<'_>| {
                Err(Error::Refused("this line fails".to_string()))
            })
            .with_description(text("fail")),
        );
    let engine = Engine::new(Arc::new(Kernel::with_meta_renderer(
        Arc::new(space),
        Arc::new(JsonRenderer),
    )));
    (engine, log)
}

fn args(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// Each line's printed answer, in order (`Noop` and the like print nothing).
fn answers(run: &ScriptRun) -> Vec<(usize, Result<String, String>)> {
    run.actions
        .iter()
        .filter_map(|(line, action)| match action {
            Action::Output(entry) => Some((*line, entry.result.clone())),
            _ => None,
        })
        .collect()
}

const GREET: &str = "#!/usr/bin/env ikigai\n\
                     # Greet someone, loudly.\n\
                     # @param who = world\n\
                     \n\
                     source urn:text:upper in={who}\n";

/// A stored script another runs with `script`: it marks its parameter, then upper-cases it.
const INNER: &str = "# @param who = world\n\
                     source urn:t:mark in={who}\n\
                     source urn:text:upper in={who}\n";

// --- comments ----------------------------------------------------------------------------

#[test]
fn a_comment_line_is_not_a_command() {
    let (engine, _) = engine();
    for line in [
        "# a comment line",
        "   # indented",
        "#!/usr/bin/env ikigai",
        "# @param who",
    ] {
        assert!(
            matches!(engine.eval(line), Action::Noop),
            "`{line}` should be a comment"
        );
    }
}

#[test]
fn a_hash_anywhere_else_keeps_its_meaning() {
    let (engine, _) = engine();
    match engine.eval("source urn:text:upper in=#243") {
        Action::Output(entry) => assert_eq!(entry.result, Ok("#243".to_string())),
        _ => panic!("expected output"),
    }
}

#[test]
fn lisp_blocks_keep_hash_lines_and_resume_comments_after_each_exit() {
    let script = ikigai_engine::Script::parse(
        "# @param x = value\n:lisp\n#t\n#f\n#\\a\n#(1 2)\n# @param inside\n{x}\n:end\n# after end\n:lisp\n#t\n\n# after blank\n:lisp\n#t\n:lisp\n# after cancel\n",
    ).unwrap();
    assert_eq!(script.params().len(), 1);
    let lines = script.bind(&args(&[])).unwrap();
    assert_eq!(
        lines,
        vec![
            (2, ":lisp"),
            (3, "#t"),
            (4, "#f"),
            (5, "#\\a"),
            (6, "#(1 2)"),
            (7, "# @param inside"),
            (8, "value"),
            (9, ":end"),
            (11, ":lisp"),
            (12, "#t"),
            (13, ""),
            (14, "# after blank"),
            (15, ":lisp"),
            (17, ":lisp"),
            (18, "# after cancel"),
        ]
        .into_iter()
        .map(|(n, line)| (n, line.to_string()))
        .collect::<Vec<_>>()
    );
    let canceled =
        ikigai_engine::Script::parse(":lisp\nignored\n:lisp\n# after cancel\n:end\n# after end\n")
            .unwrap();
    let lines = canceled.bind(&args(&[])).unwrap();
    assert_eq!(
        lines.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
        vec![1, 2, 3, 5]
    );
    assert!(ikigai_engine::Script::parse(":lisp\n{missing}\n:end\n").is_err());
}

// --- parameters --------------------------------------------------------------------------

#[test]
fn a_script_with_a_shebang_a_comment_and_a_parameter_runs() {
    let (engine, _) = engine();
    let run = engine.run_script(GREET, &BTreeMap::new());
    assert!(run.succeeded(), "{:?}", run.error);
    assert_eq!(answers(&run), vec![(5, Ok("WORLD".to_string()))]);
}

#[test]
fn a_given_parameter_answers_through_the_line() {
    let (engine, _) = engine();
    let run = engine.run_script(GREET, &args(&[("who", "brian")]));
    assert!(run.succeeded(), "{:?}", run.error);
    assert_eq!(answers(&run), vec![(5, Ok("BRIAN".to_string()))]);
}

#[test]
fn a_value_that_would_split_is_still_one_word() {
    let (engine, _) = engine();
    let run = engine.run_script(GREET, &args(&[("who", "two | \"words\"")]));
    assert!(run.succeeded(), "{:?}", run.error);
    assert_eq!(answers(&run), vec![(5, Ok("TWO | \"WORDS\"".to_string()))]);

    let quoted = "# @param who\nsource urn:text:upper \"in=hi {who}\"\n";
    let run = engine.run_script(quoted, &args(&[("who", "a \"b\"")]));
    assert!(run.succeeded(), "{:?}", run.error);
    assert_eq!(answers(&run), vec![(2, Ok("HI A \"B\"".to_string()))]);
}

#[test]
fn an_undeclared_capture_is_refused_naming_its_line_before_anything_runs() {
    let (engine, log) = engine();
    let script = "# @param who\nsource urn:t:mark in={who}\nsource urn:t:mark in={x}\n";
    let run = engine.run_script(script, &args(&[("who", "brian")]));
    let error = run.error.expect("refused");
    assert_eq!(error.line, Some(3));
    assert!(
        error
            .to_string()
            .starts_with("line 3: `{x}` names no declared parameter"),
        "{error}"
    );
    assert!(run.actions.is_empty());
    assert!(log.lock().unwrap().is_empty(), "no line may run");
}

#[test]
fn a_brace_around_something_else_is_not_a_capture() {
    let (engine, _) = engine();
    let run = engine.run_script("source urn:text:upper \"in={\\\"a\\\": {}}\"\n", &args(&[]));
    assert!(run.succeeded(), "{:?}", run.error);
    assert_eq!(answers(&run), vec![(1, Ok("{\"A\": {}}".to_string()))]);
}

#[test]
fn an_undeclared_parameter_is_refused_by_name() {
    let (engine, _) = engine();
    let run = engine.run_script(GREET, &args(&[("nobody", "x")]));
    let error = run.error.expect("refused");
    assert_eq!(
        error.to_string(),
        "the script declares no parameter `nobody` (it declares who)"
    );
}

#[test]
fn a_parameter_without_a_default_must_be_given() {
    let (engine, _) = engine();
    let run = engine.run_script("# @param who\nsource urn:text:upper in={who}\n", &args(&[]));
    let error = run.error.expect("refused");
    assert!(
        error.to_string().contains("`who` has no default"),
        "{error}"
    );
}

#[test]
fn a_malformed_declaration_is_refused_naming_its_line() {
    let (engine, _) = engine();
    for (script, line, words) in [
        ("# ok\n# @param\n", 2, "needs a name"),
        ("# @param 1st\n", 1, "identifier"),
        ("# @param a\n# @param a = b\n", 2, "declared twice"),
    ] {
        let error = engine
            .run_script(script, &args(&[]))
            .error
            .unwrap_or_else(|| panic!("`{script}` refused"));
        assert_eq!(error.line, Some(line), "{script}");
        assert!(error.message.contains(words), "{error}");
    }
}

#[test]
fn a_quoted_default_is_the_text_inside() {
    let (engine, _) = engine();
    let script = "# @param who = \"two words\"\nsource urn:text:upper in={who}\n";
    let run = engine.run_script(script, &args(&[]));
    assert_eq!(answers(&run), vec![(2, Ok("TWO WORDS".to_string()))]);
}

// --- stop on error -----------------------------------------------------------------------

#[test]
fn a_failing_line_stops_the_run_before_the_next() {
    let (engine, log) = engine();
    let script = "source urn:t:mark in=one\n\
                  # the next line fails\n\
                  source urn:t:fail in=two\n\
                  source urn:t:mark in=three\n";
    let run = engine.run_script(script, &args(&[]));
    assert!(!run.succeeded());
    let error = run.error.as_ref().expect("stopped");
    assert_eq!(error.line, Some(3));
    assert!(error.message.contains("this line fails"), "{error}");
    assert_eq!(*log.lock().unwrap(), vec!["one".to_string()]);
    assert_eq!(answers(&run).len(), 2, "line 4 never ran");
}

#[test]
fn an_unknown_command_stops_the_run_too() {
    let (engine, log) = engine();
    let script = "source urn:t:mark in=one\nfrobnicate\nsource urn:t:mark in=three\n";
    let error = engine
        .run_script(script, &args(&[]))
        .error
        .expect("stopped");
    assert_eq!(error.line, Some(2));
    assert!(
        error.message.contains("unknown command `frobnicate`"),
        "{error}"
    );
    assert_eq!(*log.lock().unwrap(), vec!["one".to_string()]);
}

#[test]
fn quit_ends_a_script_without_error() {
    let (engine, log) = engine();
    let run = engine.run_script(
        "source urn:t:mark in=one\nquit\nsource urn:t:mark in=two\n",
        &args(&[]),
    );
    assert!(run.succeeded());
    assert_eq!(*log.lock().unwrap(), vec!["one".to_string()]);
}

#[test]
fn a_doubled_brace_is_template_text_not_a_capture() {
    // Ledger #3186: a script that writes a template (`$h{{mag}}`) carries its placeholders
    // through as they are, beside a parameter of its own on the same line.
    let (engine, _) = engine();
    let script = "# @param who = world\n\
                  source urn:t:mark \"in=$h{{mag}} to {who}, {{ who }} {{who}}\"\n\
                  source urn:t:mark in=$h{{mag}}\n";
    let run = engine.run_script(script, &args(&[]));
    assert!(run.succeeded(), "{:?}", run.error);
    assert_eq!(
        answers(&run),
        vec![
            (2, Ok("$h{{mag}} to world, {{ who }} {{who}}".to_string())),
            (3, Ok("$h{{mag}}".to_string())),
        ]
    );
}

#[test]
fn an_undeclared_capture_inside_quotes_is_refused_too() {
    // Before #3186 only an unquoted capture was checked, so this one panicked the engine.
    let (engine, log) = engine();
    let run = engine.run_script("source urn:t:mark \"in=hi {x}\"\n", &args(&[]));
    let error = run.error.expect("refused");
    assert_eq!(error.line, Some(1));
    assert!(
        error.message.contains("`{x}` names no declared parameter"),
        "{error}"
    );
    assert!(log.lock().unwrap().is_empty(), "no line may run");
}

// --- a script that runs another (ledger #3185) -------------------------------------------

#[test]
fn a_script_runs_a_stored_script_as_the_repl_does() {
    let (engine, log) = engine();
    let script = "source urn:t:mark in=before\n\
                  script urn:t:inner.iki who=\"two words\"\n\
                  source urn:t:mark in=after\n";
    let run = engine.run_script(script, &args(&[]));
    assert!(run.succeeded(), "{:?}", run.error);
    assert_eq!(
        answers(&run),
        vec![
            (1, Ok("before".to_string())),
            (2, Ok("two words\nTWO WORDS".to_string())),
            (3, Ok("after".to_string())),
        ]
    );
    assert_eq!(*log.lock().unwrap(), vec!["before", "two words", "after"]);
}

#[test]
fn a_stored_script_takes_its_defaults_and_refuses_an_undeclared_parameter() {
    let (engine, _) = engine();
    match engine.eval("script urn:t:inner.iki") {
        Action::Output(entry) => assert_eq!(entry.result, Ok("world\nWORLD".to_string())),
        _ => panic!("expected output"),
    }
    let error = engine
        .run_script("script urn:t:inner.iki nobody=x\n", &args(&[]))
        .error
        .expect("refused");
    assert_eq!(error.line, Some(1));
    assert!(
        error.message.contains("declares no parameter `nobody`"),
        "{error}"
    );
}

#[test]
fn a_failing_line_of_a_stored_script_stops_both_and_names_its_line() {
    let (engine, log) = engine();
    let script = "script urn:t:inner.iki who=x\n\
                  script urn:t:inner.iki who\n\
                  source urn:t:mark in=never\n";
    let error = engine
        .run_script(script, &args(&[]))
        .error
        .expect("stopped");
    assert_eq!(error.line, Some(2));
    assert!(
        error.message.contains("`who` is not a parameter"),
        "{error}"
    );

    let script = "source urn:t:mark in=one\nscript urn:t:missing.iki\nsource urn:t:mark in=two\n";
    let error = engine
        .run_script(script, &args(&[]))
        .error
        .expect("stopped");
    assert_eq!(error.line, Some(2));
    assert!(error.message.contains("urn:t:missing.iki"), "{error}");
    assert_eq!(*log.lock().unwrap(), vec!["x", "one"]);
}

#[test]
fn a_script_that_runs_itself_is_stopped() {
    let (engine, _) = engine();
    let error = engine
        .run_script("script urn:t:loop.iki\n", &args(&[]))
        .error
        .expect("stopped");
    assert_eq!(error.line, Some(1));
    assert_eq!(
        error.message,
        "the script urn:t:loop.iki stopped at line 1: the script urn:t:loop.iki is already \
         running, so it would run itself without end: urn:t:loop.iki → urn:t:loop.iki"
    );
    // The refusal unwound the run: the same engine runs the stored script again.
    match engine.eval("script urn:t:inner.iki") {
        Action::Output(entry) => assert_eq!(entry.result, Ok("world\nWORLD".to_string())),
        _ => panic!("expected output"),
    }
}

#[test]
fn blank_line_in_lisp_block_keeps_hash_source() {
    let script = ikigai_engine::Script::parse(":lisp\n(if\n\n#t\n1 2)\n:end\n").unwrap();
    let lines = script.bind(&args(&[])).unwrap();
    assert!(lines.iter().any(|(_, line)| line == "#t"));
    let stored = EndpointSpace::new().bind(
        Exact::new("urn:t:boolean.iki"),
        FnEndpoint::new("boolean", |_: &Invocation<'_>| {
            Ok(Representation::new(
                ReprType::new("text/plain"),
                b":lisp\n(if\n\n#t\n1 2)\n:end\n".to_vec(),
            ))
        }),
    );
    let engine = Engine::new(Kernel::with_meta_renderer(
        Arc::new(ikigai_core::Fallback::new(vec![
            Arc::new(stored),
            Arc::new(ikigai_lisp::space()),
        ])),
        Arc::new(JsonRenderer),
    ));
    let expected = match engine.eval("(if #t 1 2)") {
        Action::Output(entry) => entry.result.unwrap(),
        _ => panic!("expected Lisp output"),
    };
    let run = engine.run_script(":lisp\n(if\n\n#t\n1 2)\n:end\n", &args(&[]));
    assert_eq!(answers(&run), vec![(6, Ok(expected.clone()))]);
    assert!(
        matches!(engine.eval("script urn:t:boolean.iki"), Action::Output(entry) if entry.result == Ok(expected))
    );
}

#[test]
fn nested_script_does_not_append_to_an_open_lisp_buffer() {
    let (engine, log) = engine();
    engine.eval(":lisp");
    engine.eval("(user-form)");
    let action = engine.eval_background("script urn:t:inner.iki");
    assert!(matches!(action, Action::Output(_)));
    match engine.eval(":end") {
        Action::Output(entry) => assert_eq!(entry.result, Ok("(user-form)".to_string())),
        _ => panic!("expected Lisp output"),
    }
    assert_eq!(*log.lock().unwrap(), vec!["world"]);
}

#[test]
fn nested_script_lisp_block_is_one_program_and_preserves_user_buffer() {
    let (engine, log) = engine();
    engine.eval(":lisp");
    engine.eval("(user-form)");
    let run = engine.eval_background("script urn:t:block.iki");
    match run {
        Action::Output(entry) => assert_eq!(entry.result, Ok("(+ 1\n2)\nafter".into())),
        _ => panic!("expected script output"),
    }
    assert_eq!(*log.lock().unwrap(), vec!["after"]);
    match engine.eval(":end") {
        Action::Output(entry) => assert_eq!(entry.result, Ok("(user-form)".into())),
        _ => panic!("expected user Lisp output"),
    }
}

#[test]
fn nested_script_can_cancel_its_own_block_without_canceling_user_buffer() {
    let (engine, log) = engine();
    engine.eval(":lisp");
    engine.eval("(user-form)");
    let action = engine.eval_background("script urn:t:cancel.iki");
    assert!(matches!(action, Action::Output(entry) if entry.result == Ok("after".into())));
    assert_eq!(*log.lock().unwrap(), vec!["after"]);
    assert!(
        matches!(engine.eval(":end"), Action::Output(entry) if entry.result == Ok("(user-form)".into()))
    );
}

#[test]
fn unfinished_nested_lisp_block_reports_start_and_preserves_user_buffer() {
    let (engine, _) = engine();
    engine.eval(":lisp");
    engine.eval("(user-form)");
    let action = engine.eval_background("script urn:t:bad-block.iki");
    assert!(
        matches!(action, Action::Output(entry) if entry.result == Err("the script urn:t:bad-block.iki stopped at line 1: close the open `:lisp` block with `:end`".into()))
    );
    assert!(
        matches!(engine.eval(":end"), Action::Output(entry) if entry.result == Ok("(user-form)".into()))
    );
}

#[test]
fn unmatched_and_non_bare_delimiters_report_the_script_line() {
    for (iri, message) in [
        ("urn:t:extra-end.iki", "there is no Lisp block to end with `:end`, so remove this line or open a block with `:lisp`"),
        ("urn:t:bad-mode.iki", "write `:lisp` on a line by itself"),
    ] {
        let (engine, _) = engine();
        let action = engine.eval_background(&format!("script {iri}"));
        assert!(matches!(action, Action::Output(entry) if entry.result == Err(format!("the script {iri} stopped at line 1: {message}"))));
    }
}

#[test]
fn nested_scripts_still_enforce_the_depth_limit_and_unwind() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let mut space = EndpointSpace::new();
            for index in 0..ikigai_engine::script::MAX_DEPTH {
                let target = format!("urn:t:depth:{index}");
                let next = format!("script urn:t:depth:{}", index + 1);
                space = space.bind(
                    Exact::new(target),
                    FnEndpoint::new("depth", move |_: &Invocation<'_>| {
                        Ok(Representation::new(
                            ReprType::new("text/plain"),
                            next.as_bytes().to_vec(),
                        ))
                    }),
                );
            }
            let engine = Engine::new(Arc::new(Kernel::new(Arc::new(space))));
            for _ in 0..2 {
                match engine.eval_background("script urn:t:depth:0") {
                    Action::Output(entry) => assert!(
                        entry
                            .result
                            .unwrap_err()
                            .contains("would run scripts more than 16 deep"),
                        "depth limit should refuse the next script"
                    ),
                    _ => panic!("expected depth refusal"),
                }
            }
        })
        .unwrap()
        .join()
        .unwrap();
}

#[test]
fn run_script_refuses_open_block_and_preserves_interactive_buffer() {
    let (engine, _) = engine();
    engine.eval(":lisp");
    engine.eval("(user-form)");
    let completed = engine.run_script(":lisp\n(script-form)\n:end\n", &args(&[]));
    assert_eq!(answers(&completed), vec![(3, Ok("(script-form)".into()))]);
    let run = engine.run_script("# comment\n:lisp\n(unfinished)\n", &args(&[]));
    let error = run.error.unwrap();
    assert_eq!(error.line, Some(2));
    assert_eq!(error.message, "close the open `:lisp` block with `:end`");
    assert!(
        matches!(engine.eval(":end"), Action::Output(entry) if entry.result == Ok("(user-form)".into()))
    );
}
